package postgres

import (
	"context"
)

// PromoteDue is the promoter's statement from docs/semantics.md §4.
//
// Same shape as Lease: the CTE picks the batch (UPDATE has no LIMIT) and SKIP
// LOCKED lets several promoters run without blocking each other. The UPDATE
// needs no state guard because the CTE holds the rows FOR UPDATE; a racing
// Cancel blocks, then re-checks against 'available' and still succeeds.
// ORDER BY run_at matches jobs_promote_idx, promoting oldest-due first.
func (s *Store) PromoteDue(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
		with due as (
			select id from jobs
			where state = 'scheduled' and run_at <= now()
			order by run_at
			limit $1
			for update skip locked
		)
		update jobs j
		set state = 'available', updated_at = now()
		from due
		where j.id = due.id`,
		limit)
	if err != nil {
		return 0, wrap("promote due", err)
	}
	return int(tag.RowsAffected()), nil
}
