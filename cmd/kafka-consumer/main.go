package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"task-scheduler/internal/kafka"
)

func main() {

	// Stop gracefully using Ctrl+C.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Connect to Kafka topic with a consumer group.
	consumer := kafka.NewConsumer(
		[]string{"localhost:9092"},
		"jobs",
		"task-scheduler-workers",
	)
	defer consumer.Close()

	fmt.Println("Kafka Consumer Started")
	fmt.Println("Listening for jobs...")

	// Handle incoming Kafka messages.
	handler := func(
		ctx context.Context,
		job kafka.JobMessage,
	) error {

		fmt.Println("---------------------------")
		fmt.Println("Received Job ID:", job.JobID)
		fmt.Println("Priority:", job.Priority)
		fmt.Println("Event:", job.Event)
		fmt.Println("Created At:", job.CreatedAt)
		fmt.Println("---------------------------")

		return nil
	}

	// Start consuming messages.
	if err := consumer.Consume(ctx, handler); err != nil {
		log.Fatal("Kafka consumer error:", err)
	}

	fmt.Println("Kafka Consumer Stopped")
}
