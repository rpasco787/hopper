package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// ExtendLease is the heartbeat: it moves lease_expires forward only if the
// caller still holds the lease. A miss never counts as done.
func (s *Store) ExtendLease(ctx context.Context, id, leaseID uuid.UUID, dur time.Duration) error {
	if dur <= 0 {
		return errors.New("store: extend lease: duration must be positive")
	}
	tag, err := s.pool.Exec(ctx, extendSQL, id, leaseID, dur)
	if err != nil {
		return wrap("extend lease", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	return s.classifyMiss(ctx, id, leaseID)
}

// extendSQL: $1 job id, $2 lease id, $3 duration. A variable so tests can
// EXPLAIN it. The state guard is deliberately an expression, not a bare
// comparison: it keeps the planner off jobs_reap_idx, which stale statistics
// call empty.
var extendSQL = `
		update jobs
		set lease_expires = now() + $3::interval, updated_at = now()
		where id = $1 and lease_id = $2 and (state || '') = 'leased'`
