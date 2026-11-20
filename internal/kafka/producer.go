package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// JobMessage represents a job notification sent to Kafka.
type JobMessage struct {
	JobID     string    `json:"job_id"`
	Priority  int       `json:"priority"`
	Event     string    `json:"event"`
	CreatedAt time.Time `json:"created_at"`
}

// Producer publishes job messages to Kafka.
type Producer struct {
	writer *kafkago.Writer
}

// NewProducer creates a Kafka producer.
func NewProducer(brokers []string, topic string) *Producer {
	writer := &kafkago.Writer{
		Addr:                   kafkago.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafkago.Hash{},
		RequiredAcks:           kafkago.RequireAll,
		AllowAutoTopicCreation: false,
	}

	return &Producer{
		writer: writer,
	}
}

// PublishJob sends a job notification to Kafka.
func (p *Producer) PublishJob(
	ctx context.Context,
	job JobMessage,
) error {

	if job.JobID == "" {
		return errors.New("job ID cannot be empty")
	}

	if job.Event == "" {
		job.Event = "JOB_CREATED"
	}

	if job.CreatedAt.IsZero() {
		job.CreatedAt = time.Now().UTC()
	}

	// Convert Go struct into JSON.
	data, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("marshal job: %w", err)
	}

	// Use job ID as the Kafka message key.
	message := kafkago.Message{
		Key:   []byte(job.JobID),
		Value: data,
	}

	// Publish to Kafka topic.
	err = p.writer.WriteMessages(ctx, message)
	if err != nil {
		return fmt.Errorf("publish Kafka message: %w", err)
	}

	return nil
}

// Close releases Kafka producer resources.
func (p *Producer) Close() error {
	return p.writer.Close()
}
