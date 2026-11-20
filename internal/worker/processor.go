package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

// Execute processes different types of jobs.
func Execute(ctx context.Context, job *Job) (json.RawMessage, error) {

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	switch job.Type {

	case "sum":
		var payload struct {
			Numbers []float64 `json:"numbers"`
		}

		if err := json.Unmarshal(job.Payload, &payload); err != nil {
			return nil, err
		}

		if len(payload.Numbers) == 0 {
			return nil, errors.New("numbers array is empty")
		}

		var total float64

		for _, num := range payload.Numbers {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			total += num
		}

		if math.IsNaN(total) || math.IsInf(total, 0) {
			return nil, errors.New("invalid sum result")
		}

		return json.Marshal(map[string]float64{
			"sum": total,
		})

	case "sleep":
		var payload struct {
			DurationMS int `json:"duration_ms"`
		}

		if err := json.Unmarshal(job.Payload, &payload); err != nil {
			return nil, err
		}

		if payload.DurationMS < 1 || payload.DurationMS > 30000 {
			return nil, errors.New("duration_ms must be 1..30000")
		}

		timer := time.NewTimer(
			time.Duration(payload.DurationMS) * time.Millisecond,
		)
		defer timer.Stop()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()

		case <-timer.C:
			return json.RawMessage(`{"slept":true}`), nil
		}

	case "noop":
		return json.RawMessage(`{"ok":true}`), nil

	case "send_email":
		// Simulated email; no real email is sent.
		return json.RawMessage(`{"simulated_email":true}`), nil

	case "fail", "fail_email":
		return nil, errors.New("intentional simulated failure")

	default:
		return nil, fmt.Errorf(
			"unsupported job type: %s", job.Type,
		)
	}
}

// Backoff calculates exponential retry delay.
// Retry 1 = 2 seconds, retry 2 = 4 seconds.
func Backoff(failedAttempts int) time.Duration {

	if failedAttempts < 1 {
		failedAttempts = 1
	}

	if failedAttempts > 10 {
		failedAttempts = 10
	}

	return time.Duration(1<<failedAttempts) * time.Second
}
