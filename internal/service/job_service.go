package service

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"task-scheduler/internal/model"
	"task-scheduler/internal/repository"
)

// JobService contains job-related business logic.
type JobService struct {
	repository *repository.JobRepository
}

// NewJobService creates a new job service.
func NewJobService(
	repo *repository.JobRepository,
) *JobService {
	return &JobService{
		repository: repo,
	}
}

// CreateJobRequest represents a job creation request.
type CreateJobRequest struct {
	Type       string                 `json:"type"`
	Payload    map[string]interface{} `json:"payload"`
	Priority   int                    `json:"priority"`
	MaxRetries int                    `json:"max_retries"`
}

// generateID creates a random job ID.
func generateID() (string, error) {
	bytes := make([]byte, 8)

	_, err := rand.Read(bytes)
	if err != nil {
		return "", err
	}

	return hex.EncodeToString(bytes), nil
}

// CreateJob validates and stores a new job.
func (s *JobService) CreateJob(
	request CreateJobRequest,
) (*model.Job, error) {

	if request.Type == "" {
		return nil, errors.New("job type is required")
	}

	if request.Priority < 0 {
		return nil, errors.New("priority cannot be negative")
	}

	if request.MaxRetries <= 0 {
		request.MaxRetries = 3
	}

	id, err := generateID()
	if err != nil {
		return nil, err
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

	if err := s.repository.Create(job); err != nil {
		return nil, err
	}

	return job, nil
}

// GetJob returns a job by its ID.
func (s *JobService) GetJob(
	id string,
) (*model.Job, error) {
	return s.repository.GetByID(id)
}

// GetAllJobs returns all stored jobs.
func (s *JobService) GetAllJobs() ([]*model.Job, error) {
	return s.repository.GetAll()
}

// RetryJob manually retries a DEAD job.
func (s *JobService) RetryJob(
	id string,
) (*model.Job, error) {

	if id == "" {
		return nil, errors.New("job id is required")
	}

	return s.repository.RetryDead(id)
}

// CancelJob cancels a QUEUED job.
func (s *JobService) CancelJob(
	id string,
) (*model.Job, error) {

	if id == "" {
		return nil, errors.New("job id is required")
	}

	return s.repository.CancelQueued(id)
}
