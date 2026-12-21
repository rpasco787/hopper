package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// ListDead pages the dead-letter queue (docs/semantics.md §7).
//
// Keyset paging on (finished_at, id), not OFFSET, so Redrive or Purge between
// calls can't repeat or skip rows; id breaks same-microsecond ties.
func (s *Store) ListDead(ctx context.Context, queue string, limit int, after *store.DeadCursor) ([]store.Job, error) {
	if queue == "" {
		return nil, errors.New("store: list dead: queue is required")
	}
	if limit <= 0 {
		return nil, nil
	}
	// Nil pointers become NULLs, meaning "no cursor".
	var (
		afterAt *time.Time
		afterID *uuid.UUID
	)
	if after != nil {
		afterAt, afterID = &after.FinishedAt, &after.ID
	}

	rows, err := s.pool.Query(ctx, `
		select `+jobColumns+` from jobs
		where queue = $1 and state = 'dead'
		  and ($2::timestamptz is null or (finished_at, id) > ($2::timestamptz, $3::uuid))
		order by finished_at, id
		limit $4`,
		queue, afterAt, afterID, limit)
	if err != nil {
		return nil, wrap("list dead", err)
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByName[store.Job])
	if err != nil {
		return nil, wrap("list dead", err)
	}
	if len(jobs) == 0 {
		return nil, nil
	}
	return jobs, nil
}

// Redrive makes dead jobs available again with a fresh retry budget
// (docs/semantics.md §7), keeping id, idempotency_key and lease_id. The state
// guard stops a stale redrive from resetting a job that is already running.
func (s *Store) Redrive(ctx context.Context, ids []uuid.UUID) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
		update jobs
		set state = 'available', attempts = 0, last_error = null, finished_at = null,
		    run_at = now(), updated_at = now()
		where id = any($1) and state = 'dead'`,
		ids)
	if err != nil {
		return 0, wrap("redrive", err)
	}
	return int(tag.RowsAffected()), nil
}

// Purge deletes dead rows, freeing their idempotency keys. The state guard
// means a wrong id can't delete a live job; completed and cancelled rows are
// DeleteFinished's.
func (s *Store) Purge(ctx context.Context, ids []uuid.UUID) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
		delete from jobs where id = any($1) and state = 'dead'`,
		ids)
	if err != nil {
		return 0, wrap("purge", err)
	}
	return int(tag.RowsAffected()), nil
}
