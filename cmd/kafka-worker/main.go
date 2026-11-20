package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"task-scheduler/internal/database"
	"task-scheduler/internal/kafka"
	"task-scheduler/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	logger := slog.New(
		slog.NewJSONHandler(os.Stdout, nil),
	)

	db, err := database.NewPostgresPool()
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9092"
	}

	workerID := fmt.Sprintf("kafka-worker-%d", os.Getpid())

	runner := &worker.Runner{
		DB: db,
		Config: worker.Config{
			ID:           workerID,
			Concurrency:  1,
			PollInterval: 500 * time.Millisecond,
			Lease:        15 * time.Second,
			JobTimeout:   35 * time.Second,
			Logger:       logger,
		},
	}

	consumer := kafka.NewConsumer(
		[]string{broker},
		"jobs",
		"scheduler-executors-v1",
	)
	defer consumer.Close()

	logger.Info("Kafka Job Worker Started",
		"worker", workerID,
		"broker", broker,
	)

	err = consumer.Consume(
		ctx,
		func(ctx context.Context, msg kafka.JobMessage) error {
			logger.Info("Kafka job received", "job", msg.JobID)

			return runner.ProcessKafkaJob(
				ctx,
				msg.JobID,
				workerID,
			)
		},
	)

	if err != nil {
		logger.Error("Kafka worker stopped", "error", err)
		os.Exit(1)
	}
}
