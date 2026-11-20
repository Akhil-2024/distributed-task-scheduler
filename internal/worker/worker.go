package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Job struct {
	ID         string
	Type       string
	Payload    json.RawMessage
	RetryCount int
	MaxRetries int
}

type Config struct {
	ID           string
	Concurrency  int
	PollInterval time.Duration
	Lease        time.Duration
	JobTimeout   time.Duration
	Logger       *slog.Logger
}

type Runner struct {
	DB     *pgxpool.Pool
	Config Config
}

func (r *Runner) Run(ctx context.Context) error {
	cfg := r.Config

	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	if cfg.ID == "" {
		return errors.New("worker ID is required")
	}

	if cfg.Concurrency < 1 || cfg.Concurrency > 64 {
		return errors.New("concurrency must be 1..64")
	}

	if cfg.Lease < 3*time.Second ||
		cfg.JobTimeout < time.Second {
		return errors.New("invalid lease or job timeout")
	}

	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}

	r.Config = cfg

	// Recover jobs abandoned by crashed workers.
	if err := r.recoverExpired(ctx); err != nil {
		return fmt.Errorf("recovery failed: %w", err)
	}

	var wg sync.WaitGroup

	// Background recovery monitor.
	wg.Add(1)
	go func() {
		defer wg.Done()

		ticker := time.NewTicker(cfg.Lease / 2)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				recoverCtx, cancel := context.WithTimeout(
					ctx, 5*time.Second,
				)

				err := r.recoverExpired(recoverCtx)
				cancel()

				if err != nil && ctx.Err() == nil {
					cfg.Logger.Error(
						"recovery failed",
						"error", err,
					)
				}
			}
		}
	}()

	// Start multiple concurrent workers.
	for i := 0; i < cfg.Concurrency; i++ {
		workerID := fmt.Sprintf("%s-%d", cfg.ID, i)

		wg.Add(1)

		go func(id string) {
			defer wg.Done()
			r.runLoop(ctx, id)
		}(workerID)
	}

	<-ctx.Done()

	cfg.Logger.Info("stopping new job claims")
	wg.Wait()

	return nil
}

func (r *Runner) runLoop(
	ctx context.Context,
	workerID string,
) {
	for ctx.Err() == nil {

		claimCtx, cancel := context.WithTimeout(
			ctx, 5*time.Second,
		)

		job, token, err := r.claim(claimCtx, workerID)
		cancel()

		if err != nil {

			if ctx.Err() != nil {
				return
			}

			if !errors.Is(err, pgx.ErrNoRows) {
				r.Config.Logger.Error(
					"job claim failed",
					"worker", workerID,
					"error", err,
				)
			}

			select {
			case <-ctx.Done():
				return

			case <-time.After(r.Config.PollInterval):
				continue
			}
		}

		r.Config.Logger.Info(
			"job claimed",
			"job", job.ID,
			"worker", workerID,
		)

		r.process(job, token, workerID)
	}
}

func newToken() (string, error) {
	var b [16]byte

	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}

	return hex.EncodeToString(b[:]), nil
}

// Atomically claim the highest-priority eligible job.
func (r *Runner) claim(
	ctx context.Context,
	workerID string,
) (*Job, string, error) {

	token, err := newToken()
	if err != nil {
		return nil, "", err
	}

	query := `
		WITH next_job AS (
			SELECT id
			FROM jobs
			WHERE status = 'QUEUED'
			  AND (
				  next_retry_at IS NULL
				  OR next_retry_at <= NOW()
			  )
			ORDER BY priority DESC, created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE jobs j
		SET status = 'PROCESSING',
			worker_id = $1,
			claim_token = $2,
			lease_expires_at =
				NOW() + ($3::double precision * INTERVAL '1 second'),
			started_at = NOW(),
			updated_at = NOW(),
			next_retry_at = NULL
		FROM next_job
		WHERE j.id = next_job.id
		RETURNING
			j.id,
			j.job_type,
			j.payload,
			j.retry_count,
			j.max_retries
	`

	var job Job
	var payload []byte

	err = r.DB.QueryRow(
		ctx,
		query,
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

	if err != nil {
		return nil, "", err
	}

	job.Payload = payload

	return &job, token, nil
}

// Process jobs while renewing the worker lease.
func (r *Runner) process(
	job *Job,
	token string,
	workerID string,
) {
	cfg := r.Config

	ctx, cancel := context.WithTimeout(
		context.Background(),
		cfg.JobTimeout,
	)
	defer cancel()

	heartbeatDone := make(chan struct{})

	go func() {
		defer close(heartbeatDone)

		ticker := time.NewTicker(cfg.Lease / 3)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:

				hbCtx, stop := context.WithTimeout(
					ctx, 5*time.Second,
				)

				tag, err := r.DB.Exec(
					hbCtx,
					`
					UPDATE jobs
					SET lease_expires_at =
						NOW() + ($1::double precision * INTERVAL '1 second')
					WHERE id = $2
					  AND status = 'PROCESSING'
					  AND claim_token = $3
					  AND lease_expires_at > NOW()
					`,
					cfg.Lease.Seconds(),
					job.ID,
					token,
				)
				stop()

				if err != nil || tag.RowsAffected() != 1 {
					cfg.Logger.Warn(
						"job lease lost",
						"job", job.ID,
						"worker", workerID,
						"error", err,
					)
					cancel()
					return
				}
			}
		}
	}()

	result, processErr := Execute(ctx, job)

	cancel()
	<-heartbeatDone

	finishCtx, finishCancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer finishCancel()

	// SUCCESS
	if processErr == nil {

		tag, err := r.DB.Exec(
			finishCtx,
			`
			UPDATE jobs
			SET status = 'SUCCESS',
				result = $1,
				last_error = NULL,
				next_retry_at = NULL,
				worker_id = NULL,
				claim_token = NULL,
				lease_expires_at = NULL,
				finished_at = NOW(),
				updated_at = NOW()
			WHERE id = $2
			  AND claim_token = $3
			  AND status = 'PROCESSING'
			  AND lease_expires_at > NOW()
			`,
			[]byte(result),
			job.ID,
			token,
		)

		if err != nil || tag.RowsAffected() != 1 {
			cfg.Logger.Error(
				"success update failed or lease lost",
				"job", job.ID,
				"error", err,
			)
			return
		}

		cfg.Logger.Info(
			"job completed",
			"job", job.ID,
			"worker", workerID,
		)
		return
	}

	// FAILURE / RETRY
	newRetryCount := job.RetryCount + 1
	dead := newRetryCount >= job.MaxRetries

	status := "QUEUED"
	var nextRetry *time.Time

	if dead {
		status = "DEAD"
	} else {
		t := time.Now().UTC().Add(
			Backoff(newRetryCount),
		)
		nextRetry = &t
	}

	tag, err := r.DB.Exec(
		finishCtx,
		`
		UPDATE jobs
		SET status = $1,
			retry_count = $2,
			last_error = $3,
			next_retry_at = $4,
			worker_id = NULL,
			claim_token = NULL,
			lease_expires_at = NULL,
			finished_at =
				CASE WHEN $5::boolean THEN NOW() ELSE NULL END,
			updated_at = NOW()
		WHERE id = $6
		  AND claim_token = $7
		  AND status = 'PROCESSING'
		  AND lease_expires_at > NOW()
		`,
		status,
		newRetryCount,
		processErr.Error(),
		nextRetry,
		dead,
		job.ID,
		token,
	)

	if err != nil || tag.RowsAffected() != 1 {
		cfg.Logger.Error(
			"failure update failed or lease lost",
			"job", job.ID,
			"error", err,
		)
		return
	}

	cfg.Logger.Warn(
		"job failed",
		"job", job.ID,
		"status", status,
		"attempts", newRetryCount,
		"error", processErr,
	)
}

// Recover jobs when a worker crashes or its lease expires.
func (r *Runner) recoverExpired(ctx context.Context) error {

	tag, err := r.DB.Exec(
		ctx,
		`
		UPDATE jobs
		SET retry_count = retry_count + 1,

			status = CASE
				WHEN retry_count + 1 >= max_retries
					THEN 'DEAD'
				ELSE 'QUEUED'
			END,

			last_error =
				'worker lease expired before job completed',

			next_retry_at = CASE
				WHEN retry_count + 1 >= max_retries
					THEN NULL
				ELSE NOW() +
					(
						INTERVAL '1 second' *
						POWER(2, LEAST(retry_count + 1, 10))
					)
			END,

			worker_id = NULL,
			claim_token = NULL,
			lease_expires_at = NULL,

			finished_at = CASE
				WHEN retry_count + 1 >= max_retries
					THEN NOW()
				ELSE NULL
			END,

			updated_at = NOW()

		WHERE status = 'PROCESSING'
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at <= NOW()
		`,
	)

	if err != nil {
		return err
	}

	if tag.RowsAffected() > 0 {
		r.Config.Logger.Warn(
			"abandoned jobs recovered",
			"count", tag.RowsAffected(),
		)
	}

	return nil
}
