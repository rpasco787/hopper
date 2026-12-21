package postgres

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// Ack marks a leased job completed (the guarded UPDATE in docs/semantics.md §5).
//
// lease_id is kept so a retried Ack recognises the row as already done.
func (s *Store) Ack(ctx context.Context, id, leaseID uuid.UUID) error {
	var (
		queue      string
		leasedAt   *time.Time // nullable in the schema; always set by Lease
		finishedAt time.Time
	)
	err := s.pool.QueryRow(ctx, ackSQL, id, leaseID).Scan(&queue, &leasedAt, &finishedAt)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return s.classifyMiss(ctx, id, leaseID, store.StateCompleted)
	case err != nil:
		return wrap("ack", err)
	}
	var la time.Time
	if leasedAt != nil {
		la = *leasedAt
	}
	s.obs.Completed(queue, la, finishedAt)
	return nil
}

// ackSQL is Ack's statement ($1 job id, $2 lease id); a variable so tests can
// EXPLAIN it.
//
// The guard concatenates state with an empty string before comparing: the plain
// form lets the planner pick jobs_reap_idx, which visits every leased row with
// stale stats (docs/scaling.md H3a). The expression forces the primary key.
var ackSQL = `
		update jobs
		set state = 'completed', finished_at = now(), updated_at = now()
		where id = $1 and lease_id = $2 and (state || '') = 'leased'
		returning queue, leased_at, finished_at`

// classifyMiss explains a guarded UPDATE that hit zero rows (docs/semantics.md
// §5). done lists the states the caller was reaching; a row already there under
// the same lease_id is the caller's own earlier success, so the result is nil.
//
// That nil is re-read under FOR KEY SHARE so the commit waits for the standby
// (docs/semantics.md §11 item 7). The reads are racy but only pick an error.
func (s *Store) classifyMiss(ctx context.Context, id, leaseID uuid.UUID, done ...store.State) error {
	state, curLease, err := s.readMiss(ctx, missSQL, id)
	if err != nil {
		return err
	}
	if applied(state, curLease, leaseID, done) {
		if state, curLease, err = s.readMiss(ctx, missLockedSQL, id); err != nil {
			return err
		}
		if applied(state, curLease, leaseID, done) {
			return nil // idempotent retry of an operation that already applied
		}
	}
	if state == store.StateCancelled {
		return store.ErrCancelled
	}
	return store.ErrLeaseLost
}

// missLockedSQL's lock makes an already-applied answer wait for a standby.
var (
	missSQL       = `select state, lease_id from jobs where id = $1`
	missLockedSQL = missSQL + ` for key share`
)

func (s *Store) readMiss(ctx context.Context, sql string, id uuid.UUID) (store.State, *uuid.UUID, error) {
	var (
		state    store.State
		curLease *uuid.UUID // nullable: a job that was never leased has none
	)
	err := s.pool.QueryRow(ctx, sql, id).Scan(&state, &curLease)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return "", nil, store.ErrNotFound
	case err != nil:
		return "", nil, wrap("classify miss", err)
	}
	return state, curLease, nil
}

// applied reports whether the row is the caller's own earlier attempt.
func applied(state store.State, curLease *uuid.UUID, leaseID uuid.UUID, done []store.State) bool {
	return curLease != nil && *curLease == leaseID && slices.Contains(done, state)
}
