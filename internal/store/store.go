// Package store defines the job record and the Store interface. SQL lives in
// internal/store/postgres. docs/semantics.md wins over the code.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// State is a job's lifecycle state (docs/semantics.md §2).
type State string

const (
	StateScheduled State = "scheduled"
	StateAvailable State = "available"
	StateLeased    State = "leased"
	StateCompleted State = "completed"
	StateCancelled State = "cancelled"
	// StateDead is terminal until Redrive.
	StateDead State = "dead"
)

// Errors for a guarded UPDATE that touched zero rows (docs/semantics.md §5).
var (
	ErrNotFound  error = errors.New("store: job not found")
	ErrLeaseLost error = errors.New("store: lease lost")
	ErrCancelled error = errors.New("store: job cancelled")
	ErrTerminal  error = errors.New("store: job already terminal")
)

// ErrUnavailable: the database was unreachable. The call may have taken effect,
// so retry only idempotent calls (Ack, Nack, ExtendLease, keyed Enqueue).
var ErrUnavailable = errors.New("store: database unavailable")

// ErrNotApplied: a BatchConfirmer skipped this pair; apply it alone.
var ErrNotApplied = errors.New("store: not applied in the batch")

// Terminal reports whether s is final (dead included).
func Terminal(s State) bool {
	switch s {
	case StateCompleted, StateCancelled, StateDead:
		return true
	}
	return false
}

// Job is a row of the jobs table (docs/semantics.md §3). Nullable columns are pointers.
type Job struct {
	ID       uuid.UUID       `db:"id"`
	Queue    string          `db:"queue"`
	Payload  json.RawMessage `db:"payload"`
	State    State           `db:"state"`
	Priority int16           `db:"priority"`
	RunAt    time.Time       `db:"run_at"`
	// Attempts is incremented at lease time.
	Attempts    int32 `db:"attempts"`
	MaxAttempts int32 `db:"max_attempts"`
	// LeaseID is never cleared, so re-ack is idempotent.
	LeaseID *uuid.UUID `db:"lease_id"`
	// LeasedBy and LeasedAt are observability only.
	LeasedBy       *string    `db:"leased_by"`
	LeasedAt       *time.Time `db:"leased_at"`
	LeaseExpires   *time.Time `db:"lease_expires"`
	IdempotencyKey *string    `db:"idempotency_key"`
	LastError      *string    `db:"last_error"`
	CreatedAt      time.Time  `db:"created_at"`
	UpdatedAt      time.Time  `db:"updated_at"`
	FinishedAt     *time.Time `db:"finished_at"`
}

// QueueDepth counts one queue's jobs in one state.
type QueueDepth struct {
	Queue string `db:"queue"`
	State State  `db:"state"`
	Count int64  `db:"count"`
}

// EnqueueParams is the caller-supplied part of a job. Zero RunAt means now,
// zero MaxAttempts means 5, empty Payload is stored as {}.
type EnqueueParams struct {
	Queue       string
	Payload     json.RawMessage
	Priority    int16
	RunAt       time.Time
	MaxAttempts int32
	// IdempotencyKey is optional; a duplicate (Queue, key) returns the existing job.
	IdempotencyKey *string
}

// DeadCursor is ListDead's keyset position: the last (FinishedAt, ID) seen.
type DeadCursor struct {
	FinishedAt time.Time
	ID         uuid.UUID
}

// CronSchedule is a row of cron_schedules (docs/semantics.md §13).
type CronSchedule struct {
	Name        string          `db:"name"`
	Queue       string          `db:"queue"`
	Payload     json.RawMessage `db:"payload"`
	CronExpr    string          `db:"cron_expr"`
	Timezone    string          `db:"timezone"`
	Enabled     bool            `db:"enabled"`
	Priority    int16           `db:"priority"`
	MaxAttempts int32           `db:"max_attempts"`
	// NextRunAt changes only via AdvanceSchedule.
	NextRunAt      time.Time  `db:"next_run_at"`
	LastEnqueuedAt *time.Time `db:"last_enqueued_at"`
	CreatedAt      time.Time  `db:"created_at"`
	UpdatedAt      time.Time  `db:"updated_at"`
}

// CronScheduleSpec is the caller-supplied part of a schedule. NextRunAt applies
// only on insert or when CronExpr or Timezone changed.
type CronScheduleSpec struct {
	Name, Queue, CronExpr, Timezone string
	Payload                         json.RawMessage
	Priority                        int16
	MaxAttempts                     int32
	Enabled                         bool
	NextRunAt                       time.Time
}

// TerminalStateError reports the terminal state that blocked a transition.
type TerminalStateError struct {
	State State
}

func (e *TerminalStateError) Error() string {
	return fmt.Sprintf("store: job already %s", e.State)
}

func (e *TerminalStateError) Unwrap() error { return ErrTerminal }

// QueueDepthSource reports queue depth.
type QueueDepthSource interface {
	// QueueDepths is one snapshot; empty queues are absent (docs/semantics.md §14).
	QueueDepths(ctx context.Context) ([]QueueDepth, error)
}

// Announcer hints to every broker that queues may have leasable jobs. A lost
// hint costs a poll interval (docs/semantics.md §9).
type Announcer interface {
	Announce(ctx context.Context, queues []string) error
}

// Listener receives announcements from any broker; one per shard when sharded.
type Listener interface {
	// Listen calls wake("") once listening, then wake(queue) per announcement,
	// in order, until ctx ends or the connection fails.
	Listen(ctx context.Context, wake func(queue string)) error
}

// Wakeups is an Announcer and a Listener on one database.
type Wakeups interface {
	Announcer
	Listener
}

// LeaseRef names one delivery: a job and its lease token.
type LeaseRef struct {
	ID, LeaseID uuid.UUID
}

// Extension is one heartbeat: a delivery and its extension from now.
type Extension struct {
	LeaseRef
	Duration time.Duration
}

// BatchConfirmer applies many Acks or heartbeats in one statement
// (docs/design/confirmation-batching.md). Each method returns one error per
// input, in order: nil, ErrNotApplied, or the statement's failure. It never
// waits on a row lock.
type BatchConfirmer interface {
	AckMany(ctx context.Context, refs []LeaseRef) []error
	ExtendLeaseMany(ctx context.Context, exts []Extension) []error
}

// Store is the persistence contract. Each transition is one guarded UPDATE.
type Store interface {
	// Enqueue inserts one job; inserted is false if a keyed duplicate was returned (§8).
	Enqueue(ctx context.Context, p EnqueueParams) (job Job, inserted bool, err error)

	// Lease takes up to n available jobs, priority desc then run_at. Concurrent
	// calls never return the same job.
	Lease(ctx context.Context, queues []string, n int, leaseDur time.Duration, workerID string) ([]Job, error)

	// PromoteDue makes up to limit due jobs available, most overdue first (§4).
	PromoteDue(ctx context.Context, limit int) (int, error)

	// Ack completes a leased job. A stale leaseID gets ErrLeaseLost; re-ack is nil.
	Ack(ctx context.Context, id, leaseID uuid.UUID) error

	// Nack records errMsg and retries with backoff, or dead-letters at MaxAttempts (§6).
	Nack(ctx context.Context, id, leaseID uuid.UUID, errMsg string) error

	// Cancel cancels a non-terminal job; a leased job's worker sees ErrCancelled
	// at its next heartbeat or ack. Terminal jobs give *TerminalStateError (§10).
	Cancel(ctx context.Context, id uuid.UUID) (Job, error)

	// GetJob returns one job or ErrNotFound.
	GetJob(ctx context.Context, id uuid.UUID) (Job, error)

	// ListJobs pages a queue by ascending ID; empty states means all. Not a
	// snapshot and not a hot path.
	ListJobs(ctx context.Context, queue string, states []State, limit int, after *uuid.UUID) ([]Job, error)

	// ExtendLease sets a live lease's expiry to now + dur. Guarded like Ack, but
	// a miss is never success.
	ExtendLease(ctx context.Context, id, leaseID uuid.UUID, dur time.Duration) error

	// ReapExpiredLeases retries or dead-letters up to limit expired leases.
	ReapExpiredLeases(ctx context.Context, limit int) (int, error)

	// ListDead returns dead jobs on queue in (FinishedAt, ID) order after the cursor.
	ListDead(ctx context.Context, queue string, limit int, after *DeadCursor) ([]Job, error)

	// Redrive makes dead jobs available again, resetting their attempts. Non-dead ids are ignored.
	Redrive(ctx context.Context, ids []uuid.UUID) (int, error)

	// Purge deletes dead jobs and frees their keys. Non-dead ids are ignored.
	Purge(ctx context.Context, ids []uuid.UUID) (int, error)

	// DeleteFinished deletes completed or cancelled jobs older than cutoff,
	// oldest first. Dead jobs stay until Purge. Deleting ends the key's dedup (§8).
	DeleteFinished(ctx context.Context, cutoff time.Time, limit int) (int, error)

	// DueSchedules returns due schedules, soonest first, and the database time
	// that judged them; compute next ticks from it, not time.Now (§13).
	DueSchedules(ctx context.Context, limit int) ([]CronSchedule, time.Time, error)

	// AdvanceSchedule moves the tick from -> to; false means it moved already
	// (normal during failover).
	AdvanceSchedule(ctx context.Context, name string, from, to time.Time) (bool, error)

	// UpsertSchedule inserts or updates one schedule.
	UpsertSchedule(ctx context.Context, spec CronScheduleSpec) (CronSchedule, error)

	// ListSchedules returns every schedule by name.
	ListSchedules(ctx context.Context) ([]CronSchedule, error)

	// Now returns the database's time.
	Now(ctx context.Context) (time.Time, error)

	// DeleteSchedulesExcept deletes schedules not in keep. An empty keep is
	// rejected so "lists nothing" differs from "no file loaded".
	DeleteSchedulesExcept(ctx context.Context, keep []string) (int, error)

	// TryLeadership tries to become the scheduler, or returns ErrNotLeader. It
	// holds one connection; the role frees if idle for ttl (>= 1ms), so call
	// Check well within ttl.
	TryLeadership(ctx context.Context, ttl time.Duration) (Leadership, error)
}
