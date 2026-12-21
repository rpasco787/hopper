// Package postgres implements store.Store on PostgreSQL using pgx. It is the
// only package with SQL; docs/semantics.md is authoritative where it and this
// code disagree.
package postgres

import (
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rpasco787/hopper/internal/store"
)

// Store is the Postgres-backed store.Store. It is safe for concurrent use.
type Store struct {
	pool  *pgxpool.Pool
	retry store.RetryPolicy
	obs   store.Observer
	// shard, when >= 0, is stamped into every generated job ID
	// (store.StampShard); -1 (unsharded) leaves IDs alone.
	shard int
}

var _ store.Store = (*Store)(nil)

// jobColumns is the one place the jobs column list is spelled out; it must
// agree with store.Job's db tags (matched by name, so order is free).
const jobColumns = `id, queue, payload, state, priority, run_at, attempts, max_attempts,
	lease_id, leased_by, leased_at, lease_expires, idempotency_key, last_error,
	created_at, updated_at, finished_at`

// qualify prefixes every column in list with alias. UPDATE ... FROM needs it:
// RETURNING sees both the table and the CTE, so bare names are ambiguous.
func qualify(alias, list string) string {
	cols := strings.Split(list, ",")
	for i, c := range cols {
		cols[i] = alias + "." + strings.TrimSpace(c)
	}
	return strings.Join(cols, ", ")
}

// New returns a Store over pool with the default retry policy. The caller owns
// and closes the pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, retry: store.DefaultRetryPolicy(), obs: store.NopObserver{}, shard: -1}
}

// WithShard returns a copy of s that stamps shard into every job ID it
// generates, so a sharded store can route by ID (docs/design/sharding.md).
func (s *Store) WithShard(shard int) *Store {
	clone := *s
	clone.shard = shard
	return &clone
}

// WithRetryPolicy returns a copy of s that uses p for retry backoff. The With*
// methods copy so one component's settings can't change another's Store.
func (s *Store) WithRetryPolicy(p store.RetryPolicy) *Store {
	clone := *s
	clone.retry = p
	return &clone
}

// WithObserver returns a copy of s that reports committed transitions to o.
// A nil o observes nothing.
func (s *Store) WithObserver(o store.Observer) *Store {
	if o == nil {
		o = store.NopObserver{}
	}
	clone := *s
	clone.obs = o
	return &clone
}
