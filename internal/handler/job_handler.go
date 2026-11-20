package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"

	"task-scheduler/internal/service"
)

// JobHandler handles HTTP requests for jobs.
type JobHandler struct {
	service *service.JobService
}

// NewJobHandler creates a new JobHandler.
func NewJobHandler(s *service.JobService) *JobHandler {
	return &JobHandler{
		service: s,
	}
}

// writeJSON sends a JSON response.
func writeJSON(
	w http.ResponseWriter,
	status int,
	data interface{},
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(data)
}

// HandleJobs handles:
// POST /jobs
// GET  /jobs
func (h *JobHandler) HandleJobs(
	w http.ResponseWriter,
	r *http.Request,
) {
	switch r.Method {

	case http.MethodPost:
		h.createJob(w, r)

	case http.MethodGet:
		h.getAllJobs(w, r)

	default:
		writeJSON(
			w,
			http.StatusMethodNotAllowed,
			map[string]string{
				"error": "method not allowed",
			},
		)
	}
}

// POST /jobs
// Creates a job with optional idempotency protection.
func (h *JobHandler) createJob(
	w http.ResponseWriter,
	r *http.Request,
) {
	var request service.CreateJobRequest

	err := json.NewDecoder(r.Body).Decode(&request)

	if err != nil {
		writeJSON(
			w,
			http.StatusBadRequest,
			map[string]string{
				"error": "invalid request body",
			},
		)
		return
	}

	// Read optional Idempotency-Key header.
	key := strings.TrimSpace(
		r.Header.Get("Idempotency-Key"),
	)

	if len(key) > 255 {
		writeJSON(
			w,
			http.StatusBadRequest,
			map[string]string{
				"error": "Idempotency-Key is too long",
			},
		)
		return
	}

	// Idempotent job creation.
	if key != "" {

		job, created, err := h.service.CreateJobIdempotent(
			r.Context(),
			request,
			key,
		)

		if err != nil {

			// Same key with different request.
			if errors.Is(
				err,
				service.ErrIdempotencyConflict,
			) {
				writeJSON(
					w,
					http.StatusConflict,
					map[string]string{
						"error": "idempotency key reused with different request",
					},
				)
				return
			}

			// Invalid request data.
			if errors.Is(
				err,
				service.ErrInvalidIdempotentRequest,
			) {
				writeJSON(
					w,
					http.StatusBadRequest,
					map[string]string{
						"error": err.Error(),
					},
				)
				return
			}

			// Unexpected error.
			writeJSON(
				w,
				http.StatusInternalServerError,
				map[string]string{
					"error": "failed to create idempotent job",
				},
			)
			return
		}

		// First request: 201 Created
		// Repeated request: 200 OK
		status := http.StatusOK

		if created {
			status = http.StatusCreated
		}

		writeJSON(w, status, job)
		return
	}

	// Normal job creation without Idempotency-Key.
	job, err := h.service.CreateJob(request)

	if err != nil {
		writeJSON(
			w,
			http.StatusBadRequest,
			map[string]string{
				"error": err.Error(),
			},
		)
		return
	}

	writeJSON(w, http.StatusCreated, job)
}

// GET /jobs
func (h *JobHandler) getAllJobs(
	w http.ResponseWriter,
	r *http.Request,
) {
	jobs, err := h.service.GetAllJobs()

	if err != nil {
		writeJSON(
			w,
			http.StatusInternalServerError,
			map[string]string{
				"error": "failed to retrieve jobs",
			},
		)
		return
	}

	writeJSON(w, http.StatusOK, jobs)
}

// HandleJobByID handles:
// GET    /jobs/{id}
// DELETE /jobs/{id}
// POST   /jobs/{id}/retry
func (h *JobHandler) HandleJobByID(
	w http.ResponseWriter,
	r *http.Request,
) {
	path := strings.TrimPrefix(
		r.URL.Path,
		"/jobs/",
	)

	path = strings.Trim(path, "/")

	parts := strings.Split(path, "/")

	if len(parts) == 0 || parts[0] == "" {
		writeJSON(
			w,
			http.StatusBadRequest,
			map[string]string{
				"error": "job id is required",
			},
		)
		return
	}

	if len(parts) == 1 {

		// DELETE /jobs/{id}
		if r.Method == http.MethodDelete {
			h.cancelJob(w, parts[0])
			return
		}

		// GET /jobs/{id}
		if r.Method == http.MethodGet {

			job, err := h.service.GetJob(parts[0])

			if err != nil {
				writeJSON(
					w,
					http.StatusNotFound,
					map[string]string{
						"error": "job not found",
					},
				)
				return
			}

			writeJSON(w, http.StatusOK, job)
			return
		}

		writeJSON(
			w,
			http.StatusMethodNotAllowed,
			map[string]string{
				"error": "method not allowed",
			},
		)
		return
	}

	// POST /jobs/{id}/retry
	if len(parts) == 2 &&
		parts[1] == "retry" {

		if r.Method != http.MethodPost {
			writeJSON(
				w,
				http.StatusMethodNotAllowed,
				map[string]string{
					"error": "method not allowed",
				},
			)
			return
		}

		h.retryJob(w, parts[0])
		return
	}

	writeJSON(
		w,
		http.StatusNotFound,
		map[string]string{
			"error": "invalid endpoint",
		},
	)
}

// POST /jobs/{id}/retry
// Manually retries a DEAD job.
func (h *JobHandler) retryJob(
	w http.ResponseWriter,
	id string,
) {
	job, err := h.service.RetryJob(id)

	if err != nil {

		if errors.Is(err, pgx.ErrNoRows) {

			existing, lookupErr := h.service.GetJob(id)

			// Job exists but is not DEAD.
			if lookupErr == nil && existing != nil {
				writeJSON(
					w,
					http.StatusConflict,
					map[string]string{
						"error": "only DEAD jobs can be retried",
					},
				)
				return
			}

			// Unexpected lookup error.
			if lookupErr != nil &&
				lookupErr.Error() != "job not found" {

				writeJSON(
					w,
					http.StatusInternalServerError,
					map[string]string{
						"error": "failed to check job status",
					},
				)
				return
			}

			writeJSON(
				w,
				http.StatusNotFound,
				map[string]string{
					"error": "job not found",
				},
			)
			return
		}

		writeJSON(
			w,
			http.StatusInternalServerError,
			map[string]string{
				"error": "failed to retry job",
			},
		)
		return
	}

	writeJSON(w, http.StatusOK, job)
}

// DELETE /jobs/{id}
// Cancels a QUEUED job.
func (h *JobHandler) cancelJob(
	w http.ResponseWriter,
	id string,
) {
	job, err := h.service.CancelJob(id)

	if err != nil {

		if errors.Is(err, pgx.ErrNoRows) {

			existing, lookupErr := h.service.GetJob(id)

			// Job exists but is not QUEUED.
			if lookupErr == nil && existing != nil {
				writeJSON(
					w,
					http.StatusConflict,
					map[string]string{
						"error": "only QUEUED jobs can be cancelled",
					},
				)
				return
			}

			// Unexpected lookup error.
			if lookupErr != nil &&
				lookupErr.Error() != "job not found" {

				writeJSON(
					w,
					http.StatusInternalServerError,
					map[string]string{
						"error": "failed to check job status",
					},
				)
				return
			}

			writeJSON(
				w,
				http.StatusNotFound,
				map[string]string{
					"error": "job not found",
				},
			)
			return
		}

		writeJSON(
			w,
			http.StatusInternalServerError,
			map[string]string{
				"error": "failed to cancel job",
			},
		)
		return
	}

	writeJSON(w, http.StatusOK, job)
}
