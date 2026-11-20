package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"task-scheduler/internal/database"
	"task-scheduler/internal/worker"
)

func envInt(key string, fallback int) int {
	value := os.Getenv(key)

	if value == "" {
		return fallback
	}

	result, err := strconv.Atoi(value)

	if err != nil {
		return fallback
	}

	return result
}

func main() {

	logger := slog.New(
		slog.NewJSONHandler(os.Stdout, nil),
	)

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Connect to PostgreSQL
	dbPool, err := database.NewPostgresPool()

	if err != nil {
		logger.Error(
			"failed to connect to PostgreSQL",
			"error", err,
		)
		os.Exit(1)
	}
	defer dbPool.Close()

	hostname, err := os.Hostname()

	if err != nil || hostname == "" {
		hostname = "worker"
	}

	workerID := fmt.Sprintf(
		"%s-%d-%d",
		hostname,
		os.Getpid(),
		time.Now().UnixNano(),
	)

	concurrency := envInt("WORKER_CONCURRENCY", 4)

	runner := &worker.Runner{
		DB: dbPool,

		Config: worker.Config{
			ID:          workerID,
			Concurrency: concurrency,

			PollInterval: 500 * time.Millisecond,

			Lease: time.Duration(
				envInt("JOB_LEASE_SECONDS", 15),
			) * time.Second,

			JobTimeout: time.Duration(
				envInt("JOB_TIMEOUT_SECONDS", 35),
			) * time.Second,

			Logger: logger,
		},
	}

	logger.Info(
		"worker starting",
		"worker_id", workerID,
		"concurrency", concurrency,
	)

	if err := runner.Run(ctx); err != nil {
		logger.Error(
			"worker stopped with error",
			"error", err,
		)
		os.Exit(1)
	}

	logger.Info("worker shutdown complete")
}
