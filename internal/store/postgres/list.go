package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// ListJobs pages a queue by primary key, with after as the cursor. ID order
// only roughly follows creation time. Keep filters fixed across a traversal.
func (s *Store) ListJobs(ctx context.Context, queue string, states []store.State, limit int, after *uuid.UUID) ([]store.Job, error) {
	if queue == "" {
		return nil, errors.New("store: list jobs: queue is required")
	}
	if limit <= 0 {
		return nil, nil
	}

	// nil, not empty: an empty array matches nothing.
	var filter []string
	for _, st := range states {
		filter = append(filter, string(st))
	}

	rows, err := s.pool.Query(ctx, `
		select `+jobColumns+` from jobs
		where queue = $1
		  and ($2::text[] is null or state = any($2::text[]))
		  and ($3::uuid is null or id > $3::uuid)
		order by id
		limit $4`,
		queue, filter, after, limit)
	if err != nil {
		return nil, wrap("list jobs", err)
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByName[store.Job])
	if err != nil {
		return nil, wrap("list jobs", err)
	}
	return jobs, nil
}
