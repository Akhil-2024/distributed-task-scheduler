package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"task-scheduler/internal/kafka"
)

func main() {

	// Connect to local Kafka broker.
	producer := kafka.NewProducer(
		[]string{"localhost:9092"},
		"jobs",
	)
	defer producer.Close()

	// Create a sample Kafka event.
	job := kafka.JobMessage{
		JobID:     fmt.Sprintf("test-job-%d", time.Now().UnixNano()),
		Priority:  10,
		Event:     "JOB_CREATED",
		CreatedAt: time.Now().UTC(),
	}

	// Set timeout for publishing.
	ctx, cancel := context.WithTimeout(
		context.Background(),
		15*time.Second,
	)
	defer cancel()

	fmt.Println("Publishing job to Kafka...")
	fmt.Println("Job ID:", job.JobID)

	// Publish message.
	err := producer.PublishJob(ctx, job)

	if err != nil {
		log.Fatal("Kafka publish failed: ", err)
	}

	fmt.Println("SUCCESS: Kafka message published!")
}
