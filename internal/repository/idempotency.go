package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"task-scheduler/internal/model"
)

var ErrIdempotencyConflict = errors.New(
	"idempotency key already used with a different request",
)

// CreateIdempotent creates a job, outbox event,
// and idempotency record in one transaction.
//
// Returns: job ID, whether it was newly created, error.
func (r *JobRepository) CreateIdempotent(
	ctx context.Context,
	job *model.Job,
	key string,
	requestHash string,
) (string, bool, error) {

	if job == nil || key == "" || requestHash == "" {
		return "", false, errors.New("invalid idempotency request")
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback(ctx)

	// Serialize concurrent requests using the same key.
	// Lock is released automatically when transaction ends.
	_, err = tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(
			hashtextextended($1, 0)
		)
	`, key)
	if err != nil {
		return "", false, err
	}

	var existingID string
	var existingHash string

	err = tx.QueryRow(ctx, `
		SELECT job_id, request_hash
		FROM job_idempotency
		WHERE idempotency_key = $1
	`, key).Scan(&existingID, &existingHash)

	if err == nil {
		if existingHash != requestHash {
			return "", false, ErrIdempotencyConflict
		}

		if err := tx.Commit(ctx); err != nil {
			return "", false, err
		}

		return existingID, false, nil
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		return "", false, err
	}

	payloadJSON, err := json.Marshal(job.Payload)
	if err != nil {
		return "", false, err
	}

	// Create the actual job.
	_, err = tx.Exec(ctx, `
		INSERT INTO jobs (
			id, job_type, payload, status,
			priority, retry_count, max_retries,
			created_at, updated_at
		)
		VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, $8, $9)
	`,
		job.ID,
		job.Type,
		string(payloadJSON),
		job.Status,
		job.Priority,
		job.RetryCount,
		job.MaxRetries,
		job.CreatedAt,
		job.UpdatedAt,
	)
	if err != nil {
		return "", false, fmt.Errorf("insert job: %w", err)
	}

	// Store Kafka event in the same transaction.
	event := map[string]interface{}{
		"job_id":     job.ID,
		"priority":   job.Priority,
		"event":      "JOB_CREATED",
		"created_at": job.CreatedAt,
	}

	eventJSON, err := json.Marshal(event)
	if err != nil {
		return "", false, err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO job_outbox (
			job_id, event_type, payload
		)
		VALUES ($1, $2, $3::jsonb)
	`,
		job.ID,
		"JOB_CREATED",
		string(eventJSON),
	)
	if err != nil {
		return "", false, fmt.Errorf("insert outbox: %w", err)
	}

	// Register idempotency key.
	_, err = tx.Exec(ctx, `
		INSERT INTO job_idempotency (
			idempotency_key,
			request_hash,
			job_id
		)
		VALUES ($1, $2, $3)
	`, key, requestHash, job.ID)

	if err != nil {
		return "", false, fmt.Errorf("insert idempotency key: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return "", false, err
	}

	return job.ID, true, nil
}
