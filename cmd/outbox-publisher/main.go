package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"task-scheduler/internal/database"
	"task-scheduler/internal/kafka"
)

// publishNext processes one pending outbox event.
func publishNext(
	ctx context.Context,
	db *pgxpool.Pool,
	producer *kafka.Producer,
) (bool, error) {

	// Begin a database transaction.
	tx, err := db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var outboxID int64
	var payload []byte

	// Lock one unpublished event.
	// SKIP LOCKED allows multiple publishers
	// without claiming the same row concurrently.
	err = tx.QueryRow(ctx, `
		SELECT id, payload
		FROM job_outbox
		WHERE published_at IS NULL
		ORDER BY id ASC
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`).Scan(&outboxID, &payload)

	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	// Decode the stored outbox event.
	var event kafka.JobMessage

	err = json.Unmarshal(payload, &event)

	if err == nil && event.JobID == "" {
		err = errors.New("outbox event has empty job ID")
	}

	if err == nil {
		// Publish the event to Kafka.
		publishCtx, cancel := context.WithTimeout(
			ctx,
			10*time.Second,
		)

		err = producer.PublishJob(publishCtx, event)
		cancel()
	}

	if err != nil {

		// Record failed publication attempt.
		_, updateErr := tx.Exec(ctx, `
			UPDATE job_outbox
			SET publish_attempts = publish_attempts + 1,
			    last_error = $2
			WHERE id = $1
		`, outboxID, err.Error())

		if updateErr != nil {
			return true, updateErr
		}

		if commitErr := tx.Commit(ctx); commitErr != nil {
			return true, commitErr
		}

		return true, fmt.Errorf(
			"outbox %d publish failed: %w",
			outboxID, err,
		)
	}

	// Kafka acknowledged the event.
	// Mark the outbox record as published.
	_, err = tx.Exec(ctx, `
		UPDATE job_outbox
		SET published_at = NOW(),
		    publish_attempts = publish_attempts + 1,
		    last_error = NULL
		WHERE id = $1
		  AND published_at IS NULL
	`, outboxID)

	if err != nil {
		return true, err
	}

	// Commit the published status.
	if err := tx.Commit(ctx); err != nil {
		return true, err
	}

	log.Printf(
		"Published outbox=%d job=%s to Kafka",
		outboxID,
		event.JobID,
	)

	return true, nil
}

func main() {

	// Graceful shutdown with Ctrl+C.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Connect to PostgreSQL.
	db, err := database.NewPostgresPool()
	if err != nil {
		log.Fatal("PostgreSQL connection failed: ", err)
	}
	defer db.Close()

	// Kafka broker configuration.
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9092"
	}

	producer := kafka.NewProducer(
		[]string{broker},
		"jobs",
	)
	defer producer.Close()

	log.Println("Kafka Outbox Publisher Started")
	log.Println("Broker:", broker)

	// Continuously process pending events.
	for ctx.Err() == nil {

		processed, err := publishNext(
			ctx,
			db,
			producer,
		)

		if err != nil && ctx.Err() == nil {
			log.Println("Publisher error:", err)
		}

		// Poll when queue is empty or an error occurs.
		if !processed || err != nil {

			select {
			case <-ctx.Done():
				break

			case <-time.After(2 * time.Second):
			}
		}
	}

	log.Println("Kafka Outbox Publisher Stopped")
}
