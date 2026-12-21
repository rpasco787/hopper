package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

var _ store.QueueDepthSource = (*Store)(nil)

// QueueDepths counts jobs per queue and non-terminal state, plus dead. One
// statement so all branches share a snapshot; each branch repeats its partial
// index predicate exactly. Cost grows with the non-terminal backlog.
func (s *Store) QueueDepths(ctx context.Context) ([]store.QueueDepth, error) {
	rows, err := s.pool.Query(ctx, `
		select queue, 'available' as state, count(*) as count from jobs where state = 'available' group by queue
		union all
		select queue, 'scheduled', count(*) from jobs where state = 'scheduled' group by queue
		union all
		select queue, 'leased', count(*) from jobs where state = 'leased' group by queue
		union all
		select queue, 'dead', count(*) from jobs where state = 'dead' group by queue`)
	if err != nil {
		return nil, wrap("queue depths", err)
	}
	depths, err := pgx.CollectRows(rows, pgx.RowToStructByName[store.QueueDepth])
	if err != nil {
		return nil, wrap("queue depths", err)
	}
	return depths, nil
}
