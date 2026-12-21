package postgres

import (
	"context"
	"time"
)

// DeleteFinished is the janitor's statement from docs/semantics.md §10.
//
// Batched via a CTE (DELETE has no LIMIT) so no sweep holds every row lock at
// once; SKIP LOCKED keeps several janitors from queueing behind each other.
// 'dead' is deliberately excluded: only Purge removes dead rows. ORDER BY
// finished_at matches jobs_retention_idx; oldest-first bounds retained age
// even when the janitor falls behind.
func (s *Store) DeleteFinished(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
		with old as (
			select id from jobs
			where state in ('completed', 'cancelled') and finished_at < $1
			order by finished_at
			limit $2
			for update skip locked
		)
		delete from jobs j using old where j.id = old.id`,
		cutoff, limit)
	if err != nil {
		return 0, wrap("delete finished", err)
	}
	return int(tag.RowsAffected()), nil
}
