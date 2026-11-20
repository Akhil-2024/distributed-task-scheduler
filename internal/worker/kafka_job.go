package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ProcessKafkaJob claims and processes a specific job
// received from Kafka.
//
// PostgreSQL remains the source of truth.
// Duplicate Kafka messages cannot claim the same job
// concurrently.
func (r *Runner) ProcessKafkaJob(
	ctx context.Context,
	jobID string,
	workerID string,
) error {

	if jobID == "" {
		return errors.New("empty Kafka job ID")
	}

	// Generate a unique ownership token.
	tokenBytes := make([]byte, 16)

	if _, err := rand.Read(tokenBytes); err != nil {
		return fmt.Errorf("generate claim token: %w", err)
	}

	token := hex.EncodeToString(tokenBytes)

	var job Job
	var payload []byte

	// Claim ONLY the job specified by Kafka.
	// PostgreSQL row locking prevents duplicate claims.
	err := r.DB.QueryRow(
		ctx,
		`
		WITH selected AS (
			SELECT id
			FROM jobs
			WHERE id = $1
			  AND status = 'QUEUED'
			  AND (
				  next_retry_at IS NULL
				  OR next_retry_at <= NOW()
			  )
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET status = 'PROCESSING',
		    worker_id = $2,
		    claim_token = $3,
		    lease_expires_at =
		        NOW() + ($4::double precision * INTERVAL '1 second'),
		    started_at = NOW(),
		    updated_at = NOW(),
		    next_retry_at = NULL
		FROM selected
		WHERE j.id = selected.id
		RETURNING
		    j.id,
		    j.job_type,
		    j.payload,
		    j.retry_count,
		    j.max_retries
		`,
		jobID,
		workerID,
		token,
		r.Config.Lease.Seconds(),
	).Scan(
		&job.ID,
		&job.Type,
		&payload,
		&job.RetryCount,
		&job.MaxRetries,
	)

	if errors.Is(err, pgx.ErrNoRows) {

		// The job may already be processing, completed,
		// cancelled, or waiting for its retry time.
		var status string

		checkErr := r.DB.QueryRow(
			ctx,
			`SELECT status FROM jobs WHERE id = $1`,
			jobID,
		).Scan(&status)

		if errors.Is(checkErr, pgx.ErrNoRows) {
			r.Config.Logger.Warn(
				"Kafka event ignored: job not found in PostgreSQL",
				"job", jobID,
			)
			return nil
		}

		if checkErr != nil {
			return fmt.Errorf(
				"check unclaimed job %s: %w",
				jobID,
				checkErr,
			)
		}

		r.Config.Logger.Info(
			"Kafka job not eligible for claim",
			"job", jobID,
			"status", status,
		)

		return nil
	}

	if err != nil {
		return fmt.Errorf(
			"claim Kafka job %s: %w",
			jobID,
			err,
		)
	}

	job.Payload = payload

	r.Config.Logger.Info(
		"Kafka job claimed",
		"job", job.ID,
		"worker", workerID,
	)

	// Reuse existing execution, heartbeat,
	// retry and success/failure update logic.
	r.process(&job, token, workerID)

	return nil
}
