package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"task-scheduler/internal/model"
)

// JobRepository handles PostgreSQL operations.
type JobRepository struct {
	db *pgxpool.Pool
}

// Constructor
func NewJobRepository(db *pgxpool.Pool) *JobRepository {
	return &JobRepository{
		db: db,
	}
}

// ==========================================
// 1. CREATE JOB + TRANSACTIONAL OUTBOX
// ==========================================

func (r *JobRepository) Create(job *model.Job) error {

	ctx := context.Background()

	// Convert job payload to JSON.
	payloadJSON, err := json.Marshal(job.Payload)
	if err != nil {
		return err
	}

	// Begin database transaction.
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}

	defer tx.Rollback(ctx)

	// Insert job into jobs table.
	jobQuery := `
		INSERT INTO jobs (
			id,
			job_type,
			payload,
			status,
			priority,
			retry_count,
			max_retries,
			created_at,
			updated_at
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
	`

	_, err = tx.Exec(
		ctx,
		jobQuery,
		job.ID,
		job.Type,
		payloadJSON,
		job.Status,
		job.Priority,
		job.RetryCount,
		job.MaxRetries,
		job.CreatedAt,
		job.UpdatedAt,
	)

	if err != nil {
		return err
	}

	// Prepare Kafka job-created event.
	event := map[string]interface{}{
		"job_id":     job.ID,
		"priority":   job.Priority,
		"event":      "JOB_CREATED",
		"created_at": job.CreatedAt,
	}

	eventJSON, err := json.Marshal(event)
	if err != nil {
		return err
	}

	// Insert pending event into outbox.
	outboxQuery := `
		INSERT INTO job_outbox (
			job_id,
			event_type,
			payload
		)
		VALUES ($1, $2, $3)
	`

	_, err = tx.Exec(
		ctx,
		outboxQuery,
		job.ID,
		"JOB_CREATED",
		eventJSON,
	)

	if err != nil {
		return err
	}

	// Both records are committed together.
	return tx.Commit(ctx)
}

// ==========================================
// 2. SCAN DATABASE ROW
// ==========================================

func scanJob(row interface {
	Scan(dest ...any) error
}) (*model.Job, error) {

	var job model.Job

	var payloadBytes []byte
	var resultBytes []byte

	var lastError sql.NullString
	var nextRetryAt sql.NullTime
	var workerID sql.NullString
	var startedAt sql.NullTime
	var finishedAt sql.NullTime

	err := row.Scan(
		&job.ID,
		&job.Type,
		&payloadBytes,
		&job.Status,
		&job.Priority,
		&job.RetryCount,
		&job.MaxRetries,
		&resultBytes,
		&lastError,
		&nextRetryAt,
		&workerID,
		&startedAt,
		&finishedAt,
		&job.CreatedAt,
		&job.UpdatedAt,
	)

	if err != nil {
		return nil, err
	}

	// Decode JSON payload.
	if len(payloadBytes) > 0 {
		if err := json.Unmarshal(
			payloadBytes,
			&job.Payload,
		); err != nil {
			return nil, err
		}
	}

	// Decode execution result.
	if len(resultBytes) > 0 {
		job.Result = json.RawMessage(resultBytes)
	}

	// Handle nullable fields.
	if lastError.Valid {
		value := lastError.String
		job.LastError = &value
	}

	if nextRetryAt.Valid {
		value := nextRetryAt.Time
		job.NextRetryAt = &value
	}

	if workerID.Valid {
		value := workerID.String
		job.WorkerID = &value
	}

	if startedAt.Valid {
		value := startedAt.Time
		job.StartedAt = &value
	}

	if finishedAt.Valid {
		value := finishedAt.Time
		job.FinishedAt = &value
	}

	return &job, nil
}

// ==========================================
// 3. GET JOB BY ID
// ==========================================

func (r *JobRepository) GetByID(
	id string,
) (*model.Job, error) {

	query := `
		SELECT
			id,
			job_type,
			payload,
			status,
			priority,
			retry_count,
			max_retries,
			result,
			last_error,
			next_retry_at,
			worker_id,
			started_at,
			finished_at,
			created_at,
			updated_at
		FROM jobs
		WHERE id = $1
	`

	row := r.db.QueryRow(
		context.Background(),
		query,
		id,
	)

	job, err := scanJob(row)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errors.New("job not found")
	}

	if err != nil {
		return nil, err
	}

	return job, nil
}

// ==========================================
// 4. GET ALL JOBS
// ==========================================

func (r *JobRepository) GetAll() ([]*model.Job, error) {

	query := `
		SELECT
			id,
			job_type,
			payload,
			status,
			priority,
			retry_count,
			max_retries,
			result,
			last_error,
			next_retry_at,
			worker_id,
			started_at,
			finished_at,
			created_at,
			updated_at
		FROM jobs
		ORDER BY created_at DESC
	`

	rows, err := r.db.Query(
		context.Background(),
		query,
	)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	jobs := make([]*model.Job, 0)

	for rows.Next() {

		job, err := scanJob(rows)

		if err != nil {
			return nil, err
		}

		jobs = append(jobs, job)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return jobs, nil
}

// ==========================================
// 5. MANUAL RETRY DEAD JOB
// ==========================================

func (r *JobRepository) RetryDead(
	id string,
) (*model.Job, error) {

	query := `
		UPDATE jobs
		SET
			status = 'QUEUED',
			retry_count = 0,
			last_error = NULL,
			next_retry_at = NULL,
			worker_id = NULL,
			claim_token = NULL,
			lease_expires_at = NULL,
			result = NULL,
			started_at = NULL,
			finished_at = NULL,
			updated_at = NOW()
		WHERE id = $1
		  AND status = 'DEAD'
		RETURNING
			id,
			job_type,
			payload,
			status,
			priority,
			retry_count,
			max_retries,
			result,
			last_error,
			next_retry_at,
			worker_id,
			started_at,
			finished_at,
			created_at,
			updated_at
	`

	row := r.db.QueryRow(
		context.Background(),
		query,
		id,
	)

	return scanJob(row)
}

// ==========================================
// 6. CANCEL QUEUED JOB
// ==========================================

func (r *JobRepository) CancelQueued(
	id string,
) (*model.Job, error) {

	query := `
		UPDATE jobs
		SET
			status = 'CANCELLED',
			next_retry_at = NULL,
			last_error = NULL,
			worker_id = NULL,
			claim_token = NULL,
			lease_expires_at = NULL,
			result = NULL,
			finished_at = NOW(),
			updated_at = NOW()
		WHERE id = $1
		  AND status = 'QUEUED'
		RETURNING
			id,
			job_type,
			payload,
			status,
			priority,
			retry_count,
			max_retries,
			result,
			last_error,
			next_retry_at,
			worker_id,
			started_at,
			finished_at,
			created_at,
			updated_at
	`

	row := r.db.QueryRow(
		context.Background(),
		query,
		id,
	)

	return scanJob(row)
}
