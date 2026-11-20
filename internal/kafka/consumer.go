package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	kafkago "github.com/segmentio/kafka-go"
)

// Consumer receives job events from Kafka.
type Consumer struct {
	reader *kafkago.Reader
}

// NewConsumer creates a Kafka consumer.
func NewConsumer(
	brokers []string,
	topic string,
	groupID string,
) *Consumer {

	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: groupID,

		MinBytes: 1,
		MaxBytes: 10e6,

		// New consumer groups start at earliest offset.
		StartOffset: kafkago.FirstOffset,

		// Commit offsets synchronously.
		CommitInterval: 0,
	})

	return &Consumer{
		reader: reader,
	}
}

// Consume reads messages and calls a handler.
// The message is committed only after successful handling.
func (c *Consumer) Consume(
	ctx context.Context,
	handler func(context.Context, JobMessage) error,
) error {

	if handler == nil {
		return errors.New("Kafka handler is required")
	}

	log.Println("Kafka consumer started")

	for {
		message, err := c.reader.FetchMessage(ctx)

		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			return fmt.Errorf(
				"fetch Kafka message: %w", err,
			)
		}

		var job JobMessage

		if err := json.Unmarshal(
			message.Value, &job,
		); err != nil {
			return fmt.Errorf(
				"invalid Kafka message at partition %d offset %d: %w",
				message.Partition,
				message.Offset,
				err,
			)
		}

		if job.JobID == "" {
			return fmt.Errorf(
				"missing job ID at partition %d offset %d",
				message.Partition,
				message.Offset,
			)
		}

		log.Printf(
			"Received job=%s partition=%d offset=%d",
			job.JobID,
			message.Partition,
			message.Offset,
		)

		// Process the notification.
		if err := handler(ctx, job); err != nil {
			return fmt.Errorf(
				"job %s handling failed: %w",
				job.JobID,
				err,
			)
		}

		// Acknowledge only after successful handling.
		if err := c.reader.CommitMessages(
			ctx, message,
		); err != nil {
			return fmt.Errorf(
				"commit Kafka offset: %w", err,
			)
		}

		log.Printf(
			"Committed job=%s offset=%d",
			job.JobID,
			message.Offset,
		)
	}
}

// Close releases Kafka consumer resources.
func (c *Consumer) Close() error {
	return c.reader.Close()
}
