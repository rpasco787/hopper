package postgres

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/rpasco787/hopper/internal/store"
)

// expireLease backdates lease_expires only, leaving the row as a crashed
// worker would.
func expireLease(t *testing.T, id uuid.UUID) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`update jobs set lease_expires = now() - interval '1 second' where id = $1`, id)
	require.NoError(t, err)
}

func TestReapReschedulesExpiredLease(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t).WithRetryPolicy(store.RetryPolicy{Base: 10 * time.Second, Cap: time.Minute})
	j := leaseOne(t, ctx, s, "q", "w-crashed")
	expireLease(t, j.ID)

	before := time.Now()
	n, err := s.ReapExpiredLeases(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	got := readJob(t, j.ID)
	require.Equal(t, store.StateScheduled, got.State)
	require.Equal(t, int32(1), got.Attempts, "the crashed attempt was already counted at lease time")
	require.NotNil(t, got.LastError)
	require.Equal(t, "lease expired", *got.LastError)
	require.Nil(t, got.FinishedAt)
	require.Equal(t, *j.LeaseID, *got.LeaseID, "lease_id is never cleared")

	// Same window as TestNackReschedulesWithBackoff: 10s * U(0.75, 1.25) ± 1s.
	delay := got.RunAt.Sub(before)
	require.GreaterOrEqual(t, delay, 7500*time.Millisecond-time.Second, "run_at too early: %v", delay)
	require.LessOrEqual(t, delay, 12500*time.Millisecond+time.Second, "run_at too late: %v", delay)

	// The crashed worker's token is now stale on every path.
	require.ErrorIs(t, s.Ack(ctx, j.ID, *j.LeaseID), store.ErrLeaseLost)
	require.ErrorIs(t, s.ExtendLease(ctx, j.ID, *j.LeaseID, time.Minute), store.ErrLeaseLost)
}

func TestReapDeadLettersAtMaxAttempts(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)

	_, _, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "q", MaxAttempts: 1})
	require.NoError(t, err)
	got, err := s.Lease(ctx, []string{"q"}, 1, time.Second, "w")
	require.NoError(t, err)
	require.Len(t, got, 1)
	expireLease(t, got[0].ID)

	before := time.Now()
	n, err := s.ReapExpiredLeases(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	dead := readJob(t, got[0].ID)
	require.Equal(t, store.StateDead, dead.State)
	require.NotNil(t, dead.FinishedAt)
	require.WithinDuration(t, before, *dead.FinishedAt, 2*time.Second)
	require.Equal(t, "lease expired", *dead.LastError)
	require.Equal(t, int32(1), dead.Attempts)
}

func TestReapIgnoresLiveLeases(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)
	expired := leaseOne(t, ctx, s, "q", "w")
	live := leaseOne(t, ctx, s, "q", "w")
	expireLease(t, expired.ID)

	n, err := s.ReapExpiredLeases(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	require.Equal(t, store.StateScheduled, readJob(t, expired.ID).State)
	cur := readJob(t, live.ID)
	require.Equal(t, store.StateLeased, cur.State)
	require.Nil(t, cur.LastError)
	require.WithinDuration(t, *live.LeaseExpires, *cur.LeaseExpires, time.Millisecond)
}

func TestReapHonoursLimit(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)
	enqueueN(t, ctx, s, "q", 5, 0)
	leased, err := s.Lease(ctx, []string{"q"}, 5, time.Second, "w")
	require.NoError(t, err)
	require.Len(t, leased, 5)
	for _, j := range leased {
		expireLease(t, j.ID)
	}

	n, err := s.ReapExpiredLeases(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, 2, n)

	var stillLeased int
	require.NoError(t, pool.QueryRow(ctx,
		`select count(*) from jobs where state = 'leased'`).Scan(&stillLeased))
	require.Equal(t, 3, stillLeased)

	n, err = s.ReapExpiredLeases(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 3, n)

	n, err = s.ReapExpiredLeases(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 0, n, "nothing left to reap")

	n, err = s.ReapExpiredLeases(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, 0, n, "limit <= 0 is a no-op")
}

// TestReapRacesNackWithoutDoubleProcessing proves concurrent reapers and Nacks
// on overlapping expired leases neither hang nor double-apply a failure. Half
// the jobs are Nacked with their stale lease_id; the reapers must fail the rest.
func TestReapRacesNackWithoutDoubleProcessing(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)

	const n = 20
	enqueueN(t, ctx, s, "q", n, 0)
	leased, err := s.Lease(ctx, []string{"q"}, n, 30*time.Second, "w-crashed")
	require.NoError(t, err)
	require.Len(t, leased, n)
	for _, j := range leased {
		expireLease(t, j.ID)
	}

	const reapers = 3
	var (
		mu       sync.Mutex
		nackErrs []error
		reapErrs []error
		wg       sync.WaitGroup
		start    = make(chan struct{})
	)

	for i, j := range leased {
		if i%2 != 0 {
			continue
		}
		wg.Add(1)
		go func(j store.Job) {
			defer wg.Done()
			<-start
			err := s.Nack(ctx, j.ID, *j.LeaseID, "explicit nack")
			mu.Lock()
			nackErrs = append(nackErrs, err)
			mu.Unlock()
		}(j)
	}

	for range reapers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				got, err := s.ReapExpiredLeases(ctx, 3)
				if err != nil {
					mu.Lock()
					reapErrs = append(reapErrs, err)
					mu.Unlock()
					return
				}
				if got == 0 {
					return
				}
			}
		}()
	}

	close(start)
	wg.Wait()

	for i, err := range nackErrs {
		require.NoErrorf(t, err, "nack %d", i)
	}
	for i, err := range reapErrs {
		require.NoErrorf(t, err, "reaper %d", i)
	}

	// A reaper may stop while a Nack still held a row it skipped; one final
	// sweep picks up anything left.
	_, err = s.ReapExpiredLeases(ctx, n)
	require.NoError(t, err)

	for i, j := range leased {
		got := readJob(t, j.ID)
		require.NotEqualf(t, store.StateLeased, got.State, "job %d (%s) is still leased", i, j.ID)
		require.Containsf(t, []store.State{store.StateScheduled, store.StateDead}, got.State,
			"job %d (%s) ended up in unexpected state %v", i, j.ID, got.State)
		require.NotNilf(t, got.LastError, "job %d (%s) has no last_error", i, j.ID)
		require.Containsf(t, []string{"explicit nack", leaseExpiredError}, *got.LastError,
			"job %d (%s) has unexpected last_error %q", i, j.ID, *got.LastError)
	}
}

// TestLeaseExpiryRedelivers is the docs/semantics.md §15 row "lease expiry →
// redelivered exactly once more, attempts incremented"; the dead worker's
// token is then rejected everywhere.
func TestLeaseExpiryRedelivers(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t).WithRetryPolicy(store.RetryPolicy{Base: time.Millisecond, Cap: time.Millisecond})

	enq, _, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "q"})
	require.NoError(t, err)

	first, err := s.Lease(ctx, []string{"q"}, 1, 200*time.Millisecond, "w-dies")
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, int32(1), first[0].Attempts)

	n, err := s.ReapExpiredLeases(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 0, n, "lease is still live")

	time.Sleep(300 * time.Millisecond)

	n, err = s.ReapExpiredLeases(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	time.Sleep(10 * time.Millisecond) // let the ~1ms backoff elapse on the DB clock
	promoted, err := s.PromoteDue(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 1, promoted, "the retry is due, so the promoter makes it leasable again")

	second, err := s.Lease(ctx, []string{"q"}, 10, 30*time.Second, "w-2")
	require.NoError(t, err)
	require.Len(t, second, 1, "exactly one redelivery")
	require.Equal(t, enq.ID, second[0].ID)
	require.Equal(t, int32(2), second[0].Attempts, "attempts accounts for the duplicate")
	require.NotEqual(t, *first[0].LeaseID, *second[0].LeaseID)
	require.Equal(t, "w-2", *second[0].LeasedBy)
	require.Equal(t, "lease expired", *second[0].LastError)

	require.ErrorIs(t, s.Ack(ctx, enq.ID, *first[0].LeaseID), store.ErrLeaseLost)
	require.ErrorIs(t, s.Nack(ctx, enq.ID, *first[0].LeaseID, "late"), store.ErrLeaseLost)
	require.ErrorIs(t, s.ExtendLease(ctx, enq.ID, *first[0].LeaseID, time.Minute), store.ErrLeaseLost)
	require.NoError(t, s.Ack(ctx, enq.ID, *second[0].LeaseID))
	require.Equal(t, store.StateCompleted, readJob(t, enq.ID).State)

	var total int
	require.NoError(t, pool.QueryRow(ctx, `select count(*) from jobs`).Scan(&total))
	require.Equal(t, 1, total)
}
