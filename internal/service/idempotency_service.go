package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"task-scheduler/internal/model"
	"task-scheduler/internal/repository"
)

var ErrIdempotencyConflict = repository.ErrIdempotencyConflict

var ErrInvalidIdempotentRequest = errors.New(
	"invalid job request",
)

// CreateJobIdempotent returns the same job for repeated
// requests with the same key and request content.
func (s *JobService) CreateJobIdempotent(
	ctx context.Context,
	request CreateJobRequest,
	key string,
) (*model.Job, bool, error) {

	// Validate request.
	if request.Type == "" {
		return nil, false, fmt.Errorf(
			"%w: job type is required",
			ErrInvalidIdempotentRequest,
		)
	}

	if request.Priority < 0 {
		return nil, false, fmt.Errorf(
			"%w: priority cannot be negative",
			ErrInvalidIdempotentRequest,
		)
	}

	if request.MaxRetries <= 0 {
		request.MaxRetries = 3
	}

	// Calculate deterministic request fingerprint.
	requestJSON, err := json.Marshal(request)
	if err != nil {
		return nil, false, err
	}

	hash := sha256.Sum256(requestJSON)
	requestHash := fmt.Sprintf("%x", hash)

	// Generate candidate job ID.
	id, err := generateID()
	if err != nil {
		return nil, false, err
	}

	now := time.Now()

	job := &model.Job{
		ID:         id,
		Type:       request.Type,
		Payload:    request.Payload,
		Status:     model.JobQueued,
		Priority:   request.Priority,
		RetryCount: 0,
		MaxRetries: request.MaxRetries,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	// Atomic PostgreSQL transaction:
	// Job + Kafka Outbox + Idempotency Record.
	savedID, created, err := s.repository.CreateIdempotent(
		ctx,
		job,
		key,
		requestHash,
	)

	if err != nil {
		return nil, false, err
	}

	// Return the actual saved job.
	// For repeated requests, this is the original job.
	savedJob, err := s.repository.GetByID(savedID)
	if err != nil {
		return nil, false, err
	}

	return savedJob, created, nil
}
