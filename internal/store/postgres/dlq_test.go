package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/rpasco787/hopper/internal/store"
)

// deadJob enqueues a one-shot job on queue, fails it, and returns the dead row.
func deadJob(t *testing.T, ctx context.Context, s *Store, queue string) store.Job {
	t.Helper()
	_, _, err := s.Enqueue(ctx, store.EnqueueParams{Queue: queue, MaxAttempts: 1})
	require.NoError(t, err)
	got, err := s.Lease(ctx, []string{queue}, 1, time.Second, "w")
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.NoError(t, s.Nack(ctx, got[0].ID, *got[0].LeaseID, "fatal"))
	j := readJob(t, got[0].ID)
	require.Equal(t, store.StateDead, j.State)
	return j
}

func TestListDeadPagesInFinishedOrder(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)

	want := make(map[uuid.UUID]bool)
	for range 5 {
		want[deadJob(t, ctx, s, "q").ID] = true
	}
	other := deadJob(t, ctx, s, "other") // wrong queue: must not appear
	completed := leaseOne(t, ctx, s, "q", "w")
	require.NoError(t, s.Ack(ctx, completed.ID, *completed.LeaseID)) // wrong state: must not appear

	var (
		seen   = make(map[uuid.UUID]bool)
		cursor *store.DeadCursor
		pages  int
		last   store.Job
	)
	for {
		page, err := s.ListDead(ctx, "q", 2, cursor)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		pages++
		require.LessOrEqual(t, len(page), 2)
		for _, j := range page {
			require.Equal(t, "q", j.Queue)
			require.Equal(t, store.StateDead, j.State)
			require.NotNil(t, j.FinishedAt)
			require.False(t, seen[j.ID], "job %s returned twice", j.ID)
			seen[j.ID] = true
			if pages > 1 || len(seen) > 1 {
				require.False(t, j.FinishedAt.Before(*last.FinishedAt))
			}
			last = j
		}
		cursor = &store.DeadCursor{FinishedAt: *last.FinishedAt, ID: last.ID}
	}

	require.Equal(t, 3, pages, "5 rows at 2 per page")
	require.Equal(t, want, seen)
	require.False(t, seen[other.ID])
	require.False(t, seen[completed.ID])
}

// pinFinishedAt sets rows' finished_at to at with raw SQL; the public API can't
// produce a tie.
func pinFinishedAt(t *testing.T, ids []uuid.UUID, at time.Time) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`update jobs set finished_at = $2 where id = any($1)`, ids, at)
	require.NoError(t, err)
}

// TestListDeadTiebreaksOnID: two dead jobs with the same finished_at page out
// in id order, neither repeated nor skipped.
func TestListDeadTiebreaksOnID(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)

	a := deadJob(t, ctx, s, "q")
	b := deadJob(t, ctx, s, "q")

	tie := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pinFinishedAt(t, []uuid.UUID{a.ID, b.ID}, tie)

	lo, hi := a, b
	if hi.ID.String() < lo.ID.String() {
		lo, hi = hi, lo
	}
	require.NotEqual(t, lo.ID, hi.ID)

	first1, err := s.ListDead(ctx, "q", 1, nil)
	require.NoError(t, err)
	require.Len(t, first1, 1)
	first2, err := s.ListDead(ctx, "q", 1, nil)
	require.NoError(t, err)
	require.Len(t, first2, 1)
	require.Equal(t, first1[0].ID, first2[0].ID)
	require.Equal(t, lo.ID, first1[0].ID, "lower id must sort first on a finished_at tie")

	cursor := &store.DeadCursor{FinishedAt: *first1[0].FinishedAt, ID: first1[0].ID}
	second, err := s.ListDead(ctx, "q", 1, cursor)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.Equal(t, hi.ID, second[0].ID, "higher id must be the next row, not repeated or skipped")
	require.NotEqual(t, first1[0].ID, second[0].ID)
}

func TestListDeadValidation(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)
	deadJob(t, ctx, s, "q")

	_, err := s.ListDead(ctx, "", 10, nil)
	require.Error(t, err, "queue is required")

	got, err := s.ListDead(ctx, "q", 0, nil)
	require.NoError(t, err)
	require.Nil(t, got, "limit <= 0 returns nothing, not an error")

	got, err = s.ListDead(ctx, "empty", 10, nil)
	require.NoError(t, err)
	require.Nil(t, got, "no dead jobs on that queue")
}

func rowExists(t *testing.T, id uuid.UUID) bool {
	t.Helper()
	var n int
	require.NoError(t, pool.QueryRow(context.Background(),
		`select count(*) from jobs where id = $1`, id).Scan(&n))
	return n == 1
}

// TestDeadLetter: max_attempts failures make a job dead, and Redrive makes it
// leasable again with attempts = 0 (docs/semantics.md §15).
func TestDeadLetter(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t).WithRetryPolicy(store.RetryPolicy{Base: time.Millisecond, Cap: time.Millisecond})

	enq, _, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "q", MaxAttempts: 2})
	require.NoError(t, err)

	got, err := s.Lease(ctx, []string{"q"}, 1, time.Second, "w")
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.NoError(t, s.Nack(ctx, got[0].ID, *got[0].LeaseID, "first"))
	require.Equal(t, store.StateScheduled, readJob(t, enq.ID).State)

	time.Sleep(10 * time.Millisecond)
	promoted, err := s.PromoteDue(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 1, promoted)
	got, err = s.Lease(ctx, []string{"q"}, 1, time.Second, "w")
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int32(2), got[0].Attempts)
	require.NoError(t, s.Nack(ctx, got[0].ID, *got[0].LeaseID, "second"))
	dead := readJob(t, enq.ID)
	require.Equal(t, store.StateDead, dead.State)
	require.Equal(t, "second", *dead.LastError)

	none, err := s.Lease(ctx, []string{"q"}, 1, time.Second, "w")
	require.NoError(t, err)
	require.Empty(t, none)

	before := time.Now()
	n, err := s.Redrive(ctx, []uuid.UUID{enq.ID})
	require.NoError(t, err)
	require.Equal(t, 1, n)

	r := readJob(t, enq.ID)
	require.Equal(t, store.StateAvailable, r.State)
	require.Equal(t, int32(0), r.Attempts)
	require.Equal(t, int32(2), r.MaxAttempts, "max_attempts is unchanged; the job gets a fresh budget")
	require.Nil(t, r.LastError)
	require.Nil(t, r.FinishedAt)
	require.WithinDuration(t, before, r.RunAt, 2*time.Second)
	require.Equal(t, *dead.LeaseID, *r.LeaseID, "lease_id is never cleared, even by redrive")
	require.False(t, r.UpdatedAt.Before(dead.UpdatedAt))

	got, err = s.Lease(ctx, []string{"q"}, 1, time.Second, "w")
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int32(1), got[0].Attempts)
}

func TestRedriveIgnoresNonDead(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)

	avail, _, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "q"})
	require.NoError(t, err)
	done := leaseOne(t, ctx, s, "q2", "w")
	require.NoError(t, s.Ack(ctx, done.ID, *done.LeaseID))
	dead := deadJob(t, ctx, s, "q3")

	n, err := s.Redrive(ctx, []uuid.UUID{avail.ID, done.ID, dead.ID, uuid.New()})
	require.NoError(t, err)
	require.Equal(t, 1, n, "only the dead one moves")

	require.Equal(t, store.StateAvailable, readJob(t, avail.ID).State)
	require.Equal(t, store.StateCompleted, readJob(t, done.ID).State)
	require.Equal(t, store.StateAvailable, readJob(t, dead.ID).State)

	n, err = s.Redrive(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 0, n)
}

func TestPurgeDeletesOnlyDead(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)

	done := leaseOne(t, ctx, s, "q", "w")
	require.NoError(t, s.Ack(ctx, done.ID, *done.LeaseID))
	dead := deadJob(t, ctx, s, "q")
	dead2 := deadJob(t, ctx, s, "q")

	n, err := s.Purge(ctx, []uuid.UUID{done.ID, dead.ID, uuid.New()})
	require.NoError(t, err)
	require.Equal(t, 1, n)

	require.False(t, rowExists(t, dead.ID))
	require.True(t, rowExists(t, done.ID), "a completed row is never purged here; retention owns it")
	require.True(t, rowExists(t, dead2.ID), "ids not listed are untouched")

	n, err = s.Purge(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 0, n)
}

func TestPurgeReleasesIdempotencyKey(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)

	key := "order-1"
	first, _, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "q", MaxAttempts: 1, IdempotencyKey: &key})
	require.NoError(t, err)
	got, err := s.Lease(ctx, []string{"q"}, 1, time.Second, "w")
	require.NoError(t, err)
	require.NoError(t, s.Nack(ctx, got[0].ID, *got[0].LeaseID, "fatal"))

	// The dead row still holds the key, so the duplicate gets it (§8).
	dup, inserted, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "q", IdempotencyKey: &key})
	require.NoError(t, err)
	require.False(t, inserted)
	require.Equal(t, first.ID, dup.ID)
	require.Equal(t, store.StateDead, dup.State)

	n, err := s.Purge(ctx, []uuid.UUID{first.ID})
	require.NoError(t, err)
	require.Equal(t, 1, n)

	again, inserted, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "q", IdempotencyKey: &key})
	require.NoError(t, err)
	require.True(t, inserted, "purging the row released the key")
	require.NotEqual(t, first.ID, again.ID)
}
