package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rpasco787/hopper/internal/store"
)

var _ store.BatchConfirmer = (*Store)(nil)

// batchAcquireTimeout bounds a batch's wait for a connection, so a hung dial
// answers UNAVAILABLE rather than holding the shared flight for the 5 s connect
// timeout (docs/semantics.md §11.3). Nothing is sent when it fires.
const batchAcquireTimeout = time.Second

// errNoConnection marks a batch that got no connection within the bound;
// unavailable reports it as the database's absence.
var errNoConnection = errors.New("no connection within the batch's acquire bound")

// acquireForBatch acquires a connection within batchAcquireTimeout. A caller
// deadline or cancellation that comes first is returned unchanged.
func (s *Store) acquireForBatch(ctx context.Context) (*pgxpool.Conn, error) {
	actx, cancel := context.WithTimeoutCause(ctx, batchAcquireTimeout, errNoConnection)
	defer cancel()
	conn, err := s.pool.Acquire(actx)
	if err != nil && ctx.Err() == nil && errors.Is(context.Cause(actx), errNoConnection) {
		return nil, fmt.Errorf("%w: %w", errNoConnection, err)
	}
	return conn, err
}

// ackManySQL is Ack's guarded UPDATE for every ($1 id, $2 lease id) pair, in
// one commit.
//
// SKIP LOCKED means overlapping batches can't deadlock. A skipped or
// guard-failed row is missing from RETURNING; the broker retries it with Ack.
// The state guard is written as in ackSQL.
var ackManySQL = `
	with mine as (
		select j.id
		from unnest($1::uuid[], $2::uuid[]) as c(id, lease_id)
		join jobs j on j.id = c.id and j.lease_id = c.lease_id
		where (j.state || '') = 'leased'
		for update of j skip locked
	)
	update jobs j
	set state = 'completed', finished_at = now(), updated_at = now()
	from mine
	where j.id = mine.id
	returning j.id, j.lease_id, j.queue, j.leased_at, j.finished_at`

// AckMany is Ack for many deliveries in one statement (store.BatchConfirmer).
func (s *Store) AckMany(ctx context.Context, refs []store.LeaseRef) []error {
	errs := make([]error, len(refs))
	if len(refs) == 0 {
		return errs
	}
	ids, leases := pairs(refs)
	conn, err := s.acquireForBatch(ctx)
	if err != nil {
		return fill(errs, wrap("ack many", err))
	}
	defer conn.Release()
	rows, err := conn.Query(ctx, ackManySQL, ids, leases)
	if err != nil {
		return fill(errs, wrap("ack many", err))
	}
	type completion struct {
		ref        store.LeaseRef
		queue      string
		leasedAt   *time.Time // nullable in the schema; always set by Lease
		finishedAt time.Time
	}
	var done []completion
	for rows.Next() {
		var c completion
		if err := rows.Scan(&c.ref.ID, &c.ref.LeaseID, &c.queue, &c.leasedAt, &c.finishedAt); err != nil {
			rows.Close()
			return fill(errs, wrap("ack many", err))
		}
		done = append(done, c)
	}
	if err := rows.Err(); err != nil {
		return fill(errs, wrap("ack many", err))
	}
	// Report nothing until the statement is known to have committed.
	applied := make(map[store.LeaseRef]bool, len(done))
	for _, c := range done {
		applied[c.ref] = true
		var la time.Time
		if c.leasedAt != nil {
			la = *c.leasedAt
		}
		s.obs.Completed(c.queue, la, c.finishedAt)
	}
	for i, ref := range refs {
		if !applied[ref] {
			errs[i] = store.ErrNotApplied
		}
	}
	return errs
}

// pairs splits distinct refs into the statement's two arrays.
func pairs(refs []store.LeaseRef) (ids, leases []uuid.UUID) {
	seen := make(map[store.LeaseRef]bool, len(refs))
	for _, r := range refs {
		if !seen[r] {
			seen[r] = true
			ids = append(ids, r.ID)
			leases = append(leases, r.LeaseID)
		}
	}
	return ids, leases
}

// fill sets err in every slot that holds no error yet.
func fill(errs []error, err error) []error {
	for i := range errs {
		if errs[i] == nil {
			errs[i] = err
		}
	}
	return errs
}

// extendManySQL is ExtendLease's guarded UPDATE for every ($1 id, $2 lease id,
// $3 duration µs) triple; SKIP LOCKED and the guard are as in ackManySQL.
var extendManySQL = `
	with mine as (
		select j.id, c.dur_us
		from unnest($1::uuid[], $2::uuid[], $3::int8[]) as c(id, lease_id, dur_us)
		join jobs j on j.id = c.id and j.lease_id = c.lease_id
		where (j.state || '') = 'leased'
		for update of j skip locked
	)
	update jobs j
	set lease_expires = now() + mine.dur_us * interval '1 microsecond', updated_at = now()
	from mine
	where j.id = mine.id
	returning j.id, j.lease_id`

// ExtendLeaseMany is ExtendLease for many deliveries in one statement
// (store.BatchConfirmer). A duplicate delivery uses its first duration.
func (s *Store) ExtendLeaseMany(ctx context.Context, exts []store.Extension) []error {
	errs := make([]error, len(exts))
	var (
		ids, leases []uuid.UUID
		durs        []int64
	)
	seen := make(map[store.LeaseRef]bool, len(exts))
	for i, e := range exts {
		if e.Duration <= 0 {
			errs[i] = errors.New("store: extend lease: duration must be positive")
			continue
		}
		if !seen[e.LeaseRef] {
			seen[e.LeaseRef] = true
			ids = append(ids, e.ID)
			leases = append(leases, e.LeaseID)
			durs = append(durs, e.Duration.Microseconds())
		}
	}
	if len(ids) == 0 {
		return errs
	}
	conn, err := s.acquireForBatch(ctx)
	if err != nil {
		return fill(errs, wrap("extend lease many", err))
	}
	defer conn.Release()
	rows, err := conn.Query(ctx, extendManySQL, ids, leases, durs)
	if err != nil {
		return fill(errs, wrap("extend lease many", err))
	}
	extended := make(map[store.LeaseRef]bool, len(ids))
	for rows.Next() {
		var ref store.LeaseRef
		if err := rows.Scan(&ref.ID, &ref.LeaseID); err != nil {
			rows.Close()
			return fill(errs, wrap("extend lease many", err))
		}
		extended[ref] = true
	}
	if err := rows.Err(); err != nil {
		return fill(errs, wrap("extend lease many", err))
	}
	for i, e := range exts {
		if errs[i] == nil && !extended[e.LeaseRef] {
			errs[i] = store.ErrNotApplied
		}
	}
	return errs
}
