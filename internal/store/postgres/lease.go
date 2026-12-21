package postgres

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// Lease atomically takes up to n available jobs from queues and marks them
// leased by workerID for leaseDur. Concurrent callers skip each other's locked
// rows. There is no run_at predicate: PromoteDue already moved due rows to
// available.
func (s *Store) Lease(ctx context.Context, queues []string, n int, leaseDur time.Duration, workerID string) ([]store.Job, error) {
	if len(queues) == 0 || n <= 0 {
		return nil, nil
	}
	if leaseDur <= 0 {
		return nil, errors.New("store: lease: duration must be positive")
	}

	// Dedupe: SKIP LOCKED doesn't skip our own locks, so a repeated queue would
	// come back short.
	queues = slices.Compact(slices.Sorted(slices.Values(queues)))
	rows, err := s.pool.Query(ctx, leaseSQL, queues, n, workerID, leaseDur)
	if err != nil {
		return nil, wrap("lease", err)
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByName[store.Job])
	if err != nil {
		return nil, wrap("lease", err)
	}

	// RETURNING order is arbitrary; restore the contract's ordering.
	slices.SortStableFunc(jobs, func(a, b store.Job) int {
		if c := cmp.Compare(b.Priority, a.Priority); c != 0 { // desc
			return c
		}
		return a.RunAt.Compare(b.RunAt)
	})
	if len(jobs) == 0 {
		return nil, nil
	}
	s.obs.Leased(jobs)
	return jobs, nil
}

// leaseSQL: $1 queues, $2 n, $3 worker id, $4 lease duration. A variable so
// tests can EXPLAIN it.
//
// Per queue, a LATERAL subquery walks jobs_lease_idx and stops after n
// unlocked rows, so cost is independent of the backlog. queue = any($1) would
// sort every available row.
var leaseSQL = `
	with next as (
		select c.id
		from unnest($1::text[]) as q(queue),
		lateral (
			select id, priority, run_at from jobs
			where jobs.queue = q.queue and state = 'available'
			order by priority desc, run_at
			limit $2
			for update skip locked
		) c
		order by c.priority desc, c.run_at
		limit $2
	)
	update jobs j
	set state         = 'leased',
	    lease_id      = gen_random_uuid(),
	    leased_by     = $3,
	    leased_at     = now(),
	    lease_expires = now() + $4::interval,
	    attempts      = attempts + 1,
	    updated_at    = now()
	from next
	where j.id = next.id
	returning ` + qualify("j", jobColumns)
