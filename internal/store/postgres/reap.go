package postgres

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// leaseExpiredError is what the reaper writes to last_error.
const leaseExpiredError = "lease expired"

// ReapExpiredLeases is the "Expiry" paragraph of docs/semantics.md §4: lock a
// batch of expired leases, apply the retry policy to each, commit.
//
// A transaction rather than one UPDATE because backoff is computed in Go, shared
// with Nack via store.RetryPolicy. SKIP LOCKED is for liveness, not
// correctness: a blocked SELECT would re-check state = 'leased' after a
// concurrent Nack commits (EvalPlanQual) and skip the row anyway. Ack and
// ExtendLease racing us likewise block, re-check, and get ErrLeaseLost.
// ORDER BY lease_expires matches jobs_reap_idx.
func (s *Store) ReapExpiredLeases(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, wrap("reap: begin", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once Commit has succeeded

	rows, err := tx.Query(ctx, `
		select id, queue, attempts, max_attempts from jobs
		where state = 'leased' and lease_expires < now()
		order by lease_expires
		limit $1
		for update skip locked`,
		limit)
	if err != nil {
		return 0, wrap("reap: select", err)
	}
	type expired struct {
		ID          uuid.UUID
		Queue       string
		Attempts    int32
		MaxAttempts int32
	}
	batch, err := pgx.CollectRows(rows, pgx.RowToStructByPos[expired])
	if err != nil {
		return 0, wrap("reap: collect", err)
	}
	if len(batch) == 0 {
		return 0, nil
	}

	type outcome struct {
		queue string
		dead  bool
	}
	outcomes := make([]outcome, 0, len(batch))
	for _, e := range batch {
		dead, err := s.failLeased(ctx, tx, e.ID, e.Attempts, e.MaxAttempts, leaseExpiredError)
		if err != nil {
			return 0, wrap(fmt.Sprintf("reap: row %s", e.ID), err)
		}
		outcomes = append(outcomes, outcome{queue: e.Queue, dead: dead})
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, wrap("reap: commit", err)
	}
	for _, result := range outcomes {
		s.obs.LeaseExpired(result.queue, result.dead)
	}
	return len(batch), nil
}
