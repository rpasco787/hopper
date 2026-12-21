package worker

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Job is one delivery as a handler sees it. It omits the lease token on
// purpose: the SDK owns the lease.
type Job struct {
	ID    uuid.UUID
	Queue string
	// Payload is the JSON the producer enqueued, as stored.
	Payload json.RawMessage
	// Attempt counts deliveries from 1. It is not an idempotency key; use ID
	// or a key in the payload.
	Attempt int32
	// MaxAttempts is the dead-letter threshold: an error on the last attempt
	// sends the job to dead.
	MaxAttempts int32
	// EnqueuedAt is when the row was created, not when this delivery started.
	EnqueuedAt time.Time
}

// Unmarshal decodes the JSON payload into v.
func (j Job) Unmarshal(v any) error {
	if len(j.Payload) == 0 {
		return fmt.Errorf("worker: job %s has an empty payload", j.ID)
	}
	if err := json.Unmarshal(j.Payload, v); err != nil {
		return fmt.Errorf("worker: unmarshal payload of job %s: %w", j.ID, err)
	}
	return nil
}
