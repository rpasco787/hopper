package broker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
	"github.com/rpasco787/hopper/internal/store"
)

type fakeWakeups struct {
	announceFn func(context.Context, []string) error
	listenFn   func(context.Context, func(string)) error
}

func (f *fakeWakeups) Announce(ctx context.Context, queues []string) error {
	return f.announceFn(ctx, queues)
}
func (f *fakeWakeups) Listen(ctx context.Context, wake func(string)) error {
	return f.listenFn(ctx, wake)
}

func signalled(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestWakeSignalsOnlyTheStreamsThatServeTheQueue(t *testing.T) {
	t.Parallel()
	w := newWakeups()
	a, b := make(chan struct{}, 1), make(chan struct{}, 1)
	w.subscribe(a, []string{"x", "y"})
	unsubscribeB := w.subscribe(b, []string{"z"})
	require.True(t, w.park(a, w.generation()))
	require.True(t, w.park(b, w.generation()))

	require.True(t, w.wake("y"))
	require.True(t, signalled(a))
	require.False(t, signalled(b))

	w.wake("")
	require.True(t, signalled(a), "the empty queue wakes every stream")
	require.True(t, signalled(b))

	unsubscribeB()
	require.False(t, w.wake("z"), "no stream is left to take it")
	require.False(t, signalled(b))
}

// idleStream opens a lease stream with an hour-long poll, so any delivery
// came from a wakeup. Leases find a job only once ready is set.
func idleStream(t *testing.T, st *fakeStore, ready *atomic.Bool) (hopperv1.HopperServiceClient, <-chan *hopperv1.Job, *atomic.Int64) {
	t.Helper()
	var leases atomic.Int64
	firstLease := make(chan struct{})
	st.leaseFn = func(_ context.Context, queues []string, n int, _ time.Duration, _ string) ([]store.Job, error) {
		if leases.Add(1) == 1 {
			defer close(firstLease)
		}
		if !ready.Load() {
			return nil, nil
		}
		ready.Store(false)
		return []store.Job{sampleJob(queues[0])}, nil
	}
	svc := NewService(st, Config{PollInterval: time.Hour})
	client := newTestClient(t, svc)
	stream, err := client.LeaseJobs(ctxT(t))
	require.NoError(t, err)
	require.NoError(t, stream.Send(subscribeMsg(1)))
	waitFor(t, firstLease, "the stream's first lease")

	delivered := make(chan *hopperv1.Job, 1)
	go func() {
		if resp, err := stream.Recv(); err == nil {
			delivered <- resp.GetJob()
		}
	}()
	return client, delivered, &leases
}

func TestAnEnqueueWakesAnIdleStream(t *testing.T) {
	t.Parallel()
	for _, rpc := range []string{"Enqueue", "EnqueueBatch"} {
		t.Run(rpc, func(t *testing.T) {
			t.Parallel()
			var ready atomic.Bool
			st := &fakeStore{enqueueFn: func(_ context.Context, p store.EnqueueParams) (store.Job, bool, error) {
				ready.Store(true)
				return sampleJob(p.Queue), true, nil
			}}
			client, delivered, _ := idleStream(t, st, &ready)

			spec := &hopperv1.JobSpec{Queue: "q"}
			var err error
			if rpc == "Enqueue" {
				_, err = client.Enqueue(ctxT(t), &hopperv1.EnqueueRequest{Job: spec})
			} else {
				_, err = client.EnqueueBatch(ctxT(t), &hopperv1.EnqueueBatchRequest{Jobs: []*hopperv1.JobSpec{spec}})
			}
			require.NoError(t, err)
			select {
			case job := <-delivered:
				require.Equal(t, "q", job.GetQueue())
			case <-time.After(3 * time.Second):
				t.Fatal("the idle stream was not woken; it would have waited out its hour-long poll")
			}
		})
	}
}

// Neither a delayed job nor a deduplicated enqueue wakes a stream.
func TestNoWakeupForADelayedOrDuplicateJob(t *testing.T) {
	t.Parallel()
	var ready atomic.Bool
	var calls atomic.Int64
	st := &fakeStore{enqueueFn: func(_ context.Context, p store.EnqueueParams) (store.Job, bool, error) {
		job := sampleJob(p.Queue)
		if calls.Add(1) == 1 {
			job.State = store.StateScheduled
			return job, true, nil
		}
		return job, false, nil // deduplicated
	}}
	client, _, leases := idleStream(t, st, &ready)
	for range 2 {
		_, err := client.Enqueue(ctxT(t), &hopperv1.EnqueueRequest{Job: &hopperv1.JobSpec{Queue: "q"}})
		require.NoError(t, err)
	}
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, int64(1), leases.Load(), "the stream leased again without a wakeup")
}

// Announcements queued while one is in flight go out as one more call.
func TestAnnouncementsCoalesceWhileOneIsInFlight(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	started := make(chan []string, 10)
	var calls atomic.Int64
	wakes := &fakeWakeups{
		announceFn: func(_ context.Context, queues []string) error {
			started <- queues
			if calls.Add(1) == 1 {
				<-release // the first announcement is slow
			}
			return nil
		},
		listenFn: func(ctx context.Context, _ func(string)) error { <-ctx.Done(); return ctx.Err() },
	}
	svc := NewService(&fakeStore{}, Config{Wakeups: wakes})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = svc.RunWakeups(ctx) }()

	svc.wakes.announce("a")
	var first []string
	select {
	case first = <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("no announcement")
	}
	require.Equal(t, []string{"a"}, first)
	for range 100 {
		svc.wakes.announce("b")
		svc.wakes.announce("a")
	}
	close(release)
	select {
	case second := <-started:
		require.Equal(t, []string{"a", "b"}, second)
	case <-time.After(3 * time.Second):
		t.Fatal("the pending announcements were never sent")
	}
	select {
	case extra := <-started:
		t.Fatalf("a third announcement %v: they did not coalesce", extra)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestTheListenerWakesStreamsAndReconnects(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	wakes := &fakeWakeups{
		announceFn: func(context.Context, []string) error { return nil },
		listenFn: func(ctx context.Context, wake func(string)) error {
			if calls.Add(1) == 1 {
				wake("")
				return errors.New("connection lost")
			}
			wake("q")
			<-ctx.Done()
			return ctx.Err()
		},
	}
	svc := NewService(&fakeStore{}, Config{Wakeups: wakes})
	ch := make(chan struct{}, 1)
	svc.wakes.subscribe(ch, []string{"q"})
	require.True(t, svc.wakes.park(ch, svc.wakes.generation()))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.RunWakeups(ctx) }()

	for i := range 2 { // "" from the first session, "q" from the second
		select {
		case <-ch:
		case <-time.After(3 * time.Second):
			t.Fatalf("wakeup %d never arrived", i+1)
		}
	}
	require.Equal(t, int64(2), calls.Load(), "the listener reconnected once")
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestRunWakeupsWithoutAStoreWaitsForItsContext(t *testing.T) {
	t.Parallel()
	svc := NewService(&fakeStore{}, Config{})
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var err error
	wg.Go(func() { err = svc.RunWakeups(ctx) })
	cancel()
	wg.Wait()
	require.ErrorIs(t, err, context.Canceled)
}

// Without an announcer, enqueues still wake local streams but leave nothing
// pending.
func TestLocalWakeupsDoNotRetainAnnouncementsWithoutAStore(t *testing.T) {
	t.Parallel()
	svc := NewService(&fakeStore{}, Config{})
	ch := make(chan struct{}, 1)
	defer svc.wakes.subscribe(ch, []string{"q"})()
	require.True(t, svc.wakes.park(ch, svc.wakes.generation()))

	svc.announceIfLeasable(sampleJob("q"), true)
	require.True(t, signalled(ch), "local streams still wake without a notification store")
	require.Empty(t, svc.wakes.take(), "local-only enqueues must not accumulate pending queues")
	require.False(t, signalled(svc.wakes.kick), "there is no announcer to kick")
}

// One enqueue costs one idle stream a lease, not every idle stream.
func TestAnEnqueueWakesOneIdleStreamNotEveryOne(t *testing.T) {
	t.Parallel()
	const streams = 4
	var leases atomic.Int64
	var ready atomic.Bool
	st := &fakeStore{
		leaseFn: func(_ context.Context, queues []string, _ int, _ time.Duration, _ string) ([]store.Job, error) {
			leases.Add(1)
			if ready.CompareAndSwap(true, false) {
				return []store.Job{sampleJob(queues[0])}, nil
			}
			return nil, nil
		},
		enqueueFn: func(_ context.Context, p store.EnqueueParams) (store.Job, bool, error) {
			ready.Store(true)
			return sampleJob(p.Queue), true, nil
		},
	}
	svc := NewService(st, Config{PollInterval: time.Hour})
	client := newTestClient(t, svc)

	delivered := make(chan struct{}, streams)
	for range streams {
		stream, err := client.LeaseJobs(ctxT(t))
		require.NoError(t, err)
		require.NoError(t, stream.Send(subscribeMsg(1)))
		go func() {
			if _, err := stream.Recv(); err == nil {
				delivered <- struct{}{}
			}
		}()
	}
	require.Eventually(t, func() bool { return leases.Load() == streams }, 5*time.Second, 5*time.Millisecond,
		"every stream makes its first lease")

	_, err := client.Enqueue(ctxT(t), &hopperv1.EnqueueRequest{Job: &hopperv1.JobSpec{Queue: "q"}})
	require.NoError(t, err)
	waitFor(t, delivered, "the job to reach a stream")
	require.Never(t, func() bool { return leases.Load() > streams+1 }, 300*time.Millisecond, 5*time.Millisecond,
		"only the stream that was woken may lease again; the poll interval is an hour")
	require.Len(t, delivered, 0, "one job reaches one stream")
}

// signalledSet drains every channel and returns the indexes that held a signal.
func signalledSet(chans []chan struct{}) map[int]bool {
	got := make(map[int]bool)
	for i, ch := range chans {
		if signalled(ch) {
			got[i] = true
		}
	}
	return got
}

func subscribeAll(w *wakeups, n int, queues ...string) []chan struct{} {
	chans := make([]chan struct{}, n)
	for i := range chans {
		chans[i] = make(chan struct{}, 1)
		w.subscribe(chans[i], queues)
	}
	return chans
}

// Each wake unparks a different stream, so a burst spreads across them.
func TestWakeChoosesOneParkedStreamPerCall(t *testing.T) {
	t.Parallel()
	w := newWakeups()
	chans := subscribeAll(w, 3, "x")
	for _, ch := range chans {
		require.True(t, w.park(ch, w.generation()))
	}

	woken := make(map[int]bool)
	for call := 1; call <= 3; call++ {
		require.True(t, w.wake("x"), "call %d finds a parked stream", call)
		got := signalledSet(chans)
		require.Len(t, got, 1, "call %d must signal exactly one stream", call)
		for i := range got {
			require.False(t, woken[i], "call %d signalled stream %d again", call, i)
			woken[i] = true
		}
	}
	require.Len(t, woken, 3)
	require.False(t, w.wake("x"), "every stream has been taken")
	require.Empty(t, signalledSet(chans), "and a wake nobody can take signals nobody")
}

// An unserved wake moves the generation, so a stream whose lease began
// before it cannot park and must lease again.
func TestAnUnservedWakeStopsStreamsAboutToPark(t *testing.T) {
	t.Parallel()
	w := newWakeups()
	chans := subscribeAll(w, 3, "x")
	other := make(chan struct{}, 1)
	w.subscribe(other, []string{"z"})
	w.park(other, w.generation())

	before := w.generation()
	require.False(t, w.wake("x"), "no stream on x is parked")
	require.Empty(t, signalledSet(chans), "nobody is signalled for nothing")
	require.False(t, signalled(other))

	for _, ch := range chans {
		require.False(t, w.park(ch, before), "a lease that began before the wake must run again")
	}
	for _, ch := range chans {
		require.True(t, w.park(ch, w.generation()), "a lease that began after it may wait")
	}
}

// A served wake does not make busy streams lease again.
func TestAServedWakeLeavesNothingForBusyStreamsToChase(t *testing.T) {
	t.Parallel()
	w := newWakeups()
	chans := subscribeAll(w, 2, "x")
	before := w.generation()
	require.True(t, w.park(chans[0], before))

	require.True(t, w.wake("x"))
	require.True(t, w.park(chans[1], before), "the second stream's lease may still wait")
}

func TestWakeSkipsStreamsThatAreNotParkedOrNotOnTheQueue(t *testing.T) {
	t.Parallel()
	w := newWakeups()
	chans := subscribeAll(w, 3, "x")
	elsewhere := make(chan struct{}, 1)
	w.subscribe(elsewhere, []string{"z"})
	require.True(t, w.park(elsewhere, w.generation()))

	require.True(t, w.park(chans[0], w.generation()))
	require.True(t, w.park(chans[1], w.generation()))
	w.unpark(chans[1]) // woke by its timer, or by credit

	require.True(t, w.wake("x"))
	require.Equal(t, map[int]bool{0: true}, signalledSet(chans), "only the parked stream on the queue")
	require.False(t, signalled(elsewhere))
}

func TestParkingAnUnsubscribedStreamDoesNothing(t *testing.T) {
	t.Parallel()
	w := newWakeups()
	ch := make(chan struct{}, 1)
	unsubscribe := w.subscribe(ch, []string{"x"})
	unsubscribe()

	w.park(ch, w.generation())
	require.False(t, w.wake("x"))
	require.False(t, signalled(ch))
}

// The empty queue (sent on listener reconnect) wakes every stream, parked or
// not, and makes mid-lease streams lease again.
func TestTheEmptyQueueStillWakesEveryStream(t *testing.T) {
	t.Parallel()
	w := newWakeups()
	chans := subscribeAll(w, 3, "x")
	before := w.generation()
	require.True(t, w.park(chans[0], before))

	w.wake("")
	require.Len(t, signalledSet(chans), 3)
	require.False(t, w.park(chans[1], before))
}

// settled waits until n stops changing and returns it.
func settled(t *testing.T, n *atomic.Int64) int64 {
	t.Helper()
	last, stableSince := n.Load(), time.Now()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if cur := n.Load(); cur != last {
			last, stableSince = cur, time.Now()
		} else if time.Since(stableSince) >= 100*time.Millisecond {
			return last
		}
	}
	t.Fatal("the stream never went quiet")
	return 0
}

// jobStream opens one stream with credit 16 on a broker that never polls. The
// store counts every lease.
func jobStream(t *testing.T) (client hopperv1.HopperServiceClient, stream hopperv1.HopperService_LeaseJobsClient, leases *atomic.Int64) {
	t.Helper()
	leases = new(atomic.Int64)
	var available atomic.Int64
	st := &fakeStore{
		leaseFn: func(_ context.Context, queues []string, _ int, _ time.Duration, _ string) ([]store.Job, error) {
			leases.Add(1)
			if available.Add(-1) >= 0 {
				return []store.Job{sampleJob(queues[0])}, nil
			}
			available.Add(1)
			return nil, nil
		},
		enqueueFn: func(_ context.Context, p store.EnqueueParams) (store.Job, bool, error) {
			available.Add(1)
			return sampleJob(p.Queue), true, nil
		},
	}
	client = newTestClient(t, NewService(st, Config{PollInterval: time.Hour}))
	stream, err := client.LeaseJobs(ctxT(t))
	require.NoError(t, err)
	require.NoError(t, stream.Send(subscribeMsg(16)))
	require.Equal(t, int64(1), settled(t, leases), "the first lease finds an empty queue")
	return client, stream, leases
}

// A short batch means the queue is drained, so the stream waits for a wakeup.
func TestAShortBatchDoesNotLeaseAgainAtOnce(t *testing.T) {
	t.Parallel()
	client, stream, leases := jobStream(t)

	_, err := client.Enqueue(ctxT(t), &hopperv1.EnqueueRequest{Job: &hopperv1.JobSpec{Queue: "q"}})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.NoError(t, err)

	require.Equal(t, int64(2), settled(t, leases), "one lease for the empty start, one for the job, none after")
}

// Returned credit does not trigger a lease on an idle stream that still has
// credit.
func TestReturnedCreditDoesNotWakeAStreamThatStillHasCredit(t *testing.T) {
	t.Parallel()
	client, stream, leases := jobStream(t)

	_, err := client.Enqueue(ctxT(t), &hopperv1.EnqueueRequest{Job: &hopperv1.JobSpec{Queue: "q"}})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.NoError(t, err)
	before := settled(t, leases)

	require.NoError(t, stream.Send(creditMsg(1)))
	require.Never(t, func() bool { return leases.Load() > before }, 300*time.Millisecond, 5*time.Millisecond,
		"a credit message must not cost a lease while the stream still has credit")
}

// A lease whose snapshot predates an enqueue returns empty; the stream must
// still lease again rather than wait out its hour-long poll.
func TestAnEnqueueDuringAnEmptyLeaseIsNotMissed(t *testing.T) {
	t.Parallel()
	var leases, available atomic.Int64
	release := make(chan struct{})
	st := &fakeStore{
		leaseFn: func(ctx context.Context, queues []string, _ int, _ time.Duration, _ string) ([]store.Job, error) {
			if leases.Add(1) == 1 {
				select {
				case <-release: // the snapshot this lease read predates the enqueue
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			if available.Add(-1) >= 0 {
				return []store.Job{sampleJob(queues[0])}, nil
			}
			available.Add(1)
			return nil, nil
		},
		enqueueFn: func(_ context.Context, p store.EnqueueParams) (store.Job, bool, error) {
			available.Add(1)
			return sampleJob(p.Queue), true, nil
		},
	}
	client := newTestClient(t, NewService(st, Config{PollInterval: time.Hour}))
	stream, err := client.LeaseJobs(ctxT(t))
	require.NoError(t, err)
	require.NoError(t, stream.Send(subscribeMsg(1)))
	require.Eventually(t, func() bool { return leases.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
		"the first lease is in flight")

	_, err = client.Enqueue(ctxT(t), &hopperv1.EnqueueRequest{Job: &hopperv1.JobSpec{Queue: "q"}})
	require.NoError(t, err)
	close(release)

	delivered := make(chan struct{})
	go func() {
		if _, err := stream.Recv(); err == nil {
			close(delivered)
		}
	}()
	select {
	case <-delivered:
	case <-time.After(3 * time.Second):
		t.Fatal("the enqueue landed during the lease and the stream went to sleep on it")
	}
}

// Only an enqueue no local idle stream took is announced to other brokers.
func TestOnlyAnEnqueueNoLocalStreamTookIsAnnounced(t *testing.T) {
	t.Parallel()
	var announced atomic.Int64
	wakes := &fakeWakeups{
		announceFn: func(_ context.Context, queues []string) error {
			announced.Add(int64(len(queues)))
			return nil
		},
		listenFn: func(ctx context.Context, _ func(string)) error { <-ctx.Done(); return ctx.Err() },
	}
	svc := NewService(&fakeStore{}, Config{Wakeups: wakes})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = svc.RunWakeups(ctx) }()

	ch := make(chan struct{}, 1)
	svc.wakes.subscribe(ch, []string{"q"})
	require.True(t, svc.wakes.park(ch, svc.wakes.generation()))

	svc.announceIfLeasable(sampleJob("q"), true)
	require.True(t, signalled(ch), "the idle stream is woken")
	require.Never(t, func() bool { return announced.Load() > 0 }, 200*time.Millisecond, 5*time.Millisecond,
		"a job a local stream took is not announced")

	svc.announceIfLeasable(sampleJob("q"), true)
	require.Eventually(t, func() bool { return announced.Load() == 1 }, 3*time.Second, 5*time.Millisecond,
		"with no idle stream left here, the other brokers are told")
}

// A reconnect after a failure is logged at info with its downtime; the first
// connect is not a reconnect.
func TestTheListenerLogsItsReconnectAtInfo(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	back := make(chan struct{})
	wakes := &fakeWakeups{
		announceFn: func(context.Context, []string) error { return nil },
		listenFn: func(ctx context.Context, wake func(string)) error {
			wake("")
			if calls.Add(1) == 1 {
				return errors.New("connection lost")
			}
			close(back)
			<-ctx.Done()
			return ctx.Err()
		},
	}
	logger, buf := captureJSONLogs(slog.LevelInfo)
	svc := NewService(&fakeStore{}, Config{Wakeups: wakes, Logger: logger})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.RunWakeups(ctx) }()
	select {
	case <-back:
	case <-time.After(3 * time.Second):
		t.Fatal("the listener never reconnected")
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	lines := decodeJSONLogs(t, buf) // safe: RunWakeups has returned
	require.Len(t, logMessages(lines, "wakeup listener stopped; lease streams poll until it reconnects"), 1)
	reconnected := logMessages(lines, "wakeup listener reconnected")
	require.Len(t, reconnected, 1, "only the connect after a failure is a reconnect")
	require.Equal(t, "INFO", reconnected[0]["level"])
	require.NotEmpty(t, reconnected[0]["down_for"])
}
