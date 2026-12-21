package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// defaultMaxAttempts is the dead-letter threshold when EnqueueParams leaves
// MaxAttempts at zero (docs/semantics.md §6).
const defaultMaxAttempts int32 = 5

// Enqueue inserts one job and returns the stored row; inserted is false when
// an existing row with the same idempotency key is returned instead.
//
// The initial state is chosen in SQL by the database clock, so a skewed app
// clock can't make a not-yet-due job 'available' (docs/semantics.md §4).
//
// Dedup (§8): the conflict target repeats jobs_idem_uidx's partial predicate so
// Postgres can infer the index. The lookup is a separate statement, not a CTE:
// one snapshot would miss the concurrent inserter's row. The loop retries if
// the row is purged between insert and lookup.
func (s *Store) Enqueue(ctx context.Context, p store.EnqueueParams) (store.Job, bool, error) {
	if p.Queue == "" {
		return store.Job{}, false, errors.New("store: enqueue: queue is required")
	}

	payload := p.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	maxAttempts := p.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = defaultMaxAttempts
	}
	// nil so the SQL coalesces it to the database's now().
	var runAt *time.Time
	if !p.RunAt.IsZero() {
		runAt = &p.RunAt
	}

	for range 3 {
		// UUIDv7 keeps primary-key inserts at the B-tree's right edge.
		id, err := uuid.NewV7()
		if err != nil {
			return store.Job{}, false, wrap("enqueue: generate id", err)
		}
		if s.shard >= 0 {
			id = store.StampShard(id, s.shard)
		}

		// $6 needs the cast: Postgres can't infer its type inside the CASE.
		rows, err := s.pool.Query(ctx, `
			insert into jobs (id, queue, payload, priority, max_attempts, run_at, idempotency_key, state)
			values (
				$1, $2, $3, $4, $5,
				coalesce($6::timestamptz, now()),
				$7,
				case when coalesce($6::timestamptz, now()) <= now() then 'available' else 'scheduled' end
			)
			on conflict (queue, idempotency_key) where idempotency_key is not null do nothing
			returning `+jobColumns,
			id, p.Queue, payload, p.Priority, maxAttempts, runAt, p.IdempotencyKey,
		)
		if err != nil {
			return store.Job{}, false, wrap("enqueue", err)
		}
		job, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[store.Job])
		switch {
		case err == nil:
			s.obs.Enqueued(job.Queue)
			return job, true, nil
		case !errors.Is(err, pgx.ErrNoRows):
			return store.Job{}, false, wrap("enqueue", err)
		}

		// DO NOTHING fired: the conflicting row is committed and visible here.
		rows, err = s.pool.Query(ctx, dedupSQL, p.Queue, p.IdempotencyKey)
		if err != nil {
			return store.Job{}, false, wrap("enqueue: lookup", err)
		}
		existing, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[store.Job])
		switch {
		case err == nil:
			return existing, false, nil
		case !errors.Is(err, pgx.ErrNoRows):
			return store.Job{}, false, wrap("enqueue: lookup", err)
		}
		// Deleted under us; the key is free, so retry the insert.
	}
	return store.Job{}, false, fmt.Errorf(
		"store: enqueue: queue %q: the conflicting row for this idempotency key was deleted three times mid-insert",
		p.Queue)
}

// dedupSQL is Enqueue's lookup of the row its insert deferred to.
//
// FOR KEY SHARE writes WAL, so this commit waits for the standby in case the
// found row's own wait was cancelled (docs/semantics.md §11 item 7).
var dedupSQL = `select ` + jobColumns + ` from jobs where queue = $1 and idempotency_key = $2 for key share`
