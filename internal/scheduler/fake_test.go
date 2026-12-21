package scheduler

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/rpasco787/hopper/internal/store"
)

// barrier bounds harness waits, so a stuck test fails before go test's timeout.
const barrier = 10 * time.Second

// dueResponse is one scripted answer to DueSchedules.
type dueResponse struct {
	schedules []store.CronSchedule
	dbNow     time.Time
}

type advanceCall struct {
	name     string
	from, to time.Time
}

// fakeStore is a mutex-guarded in-memory Store. It never calls require from
// Run's goroutine, and accessors return copies.
type fakeStore struct {
	mu sync.Mutex

	// leadership
	leaderHeld     bool
	termLimit      int // 0 = unlimited terms may be won
	termsStarted   int
	tryLeaderCalls int
	ttls           []time.Duration // ttl passed on each TryLeadership call
	tryLeaderErr   error           // when set, TryLeadership always fails with this
	checkErr       error           // when set, every Check fails with this
	checkFailAfter int             // when > 0, Check fails once len(dueCalls) >= this
	checks         int
	releases       int

	// A hanging call blocks until its context ends. checkHangsFrom: the Nth
	// Check (1-based) and later hang; 0 never. deadlines records per call name
	// how long its context had left; -1 means no deadline.
	tryHangs, dueHangs, nowHangs bool
	checkHangsFrom               int
	deadlines                    map[string][]time.Duration

	// events is an ordered log of "check"/"due".
	events []string

	// due schedules
	dueScript  []dueResponse // the last entry repeats once the rest are consumed
	dueCalls   []int         // limit passed on each call, in arrival order
	dueErrOnce error         // returned on the first call only, then cleared

	// advance
	advanceCalls []advanceCall
	advanceHook  func(name string, from, to time.Time) (bool, error) // default: true, nil

	// enqueue, deduped on (queue, idempotency key) like the real unique index
	enqueued   []store.EnqueueParams
	dedup      map[string]store.Job
	enqueueErr error

	// now
	now      time.Time
	nowCalls int
	nowErr   error

	// upsert / delete. existing holds the names of rows in the table.
	upserts   []store.CronScheduleSpec
	upsertErr error
	deletes   [][]string
	existing  map[string]bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{now: time.Now(), dedup: map[string]store.Job{}, existing: map[string]bool{}, deadlines: map[string][]time.Duration{}}
}

// hang records ctx's remaining time and, if block, waits for ctx to end.
// Callers hold f.mu; hang releases it while waiting.
func (f *fakeStore) hang(ctx context.Context, call string, block bool) error {
	left := time.Duration(-1)
	if dl, ok := ctx.Deadline(); ok {
		left = time.Until(dl)
	}
	f.deadlines[call] = append(f.deadlines[call], left)
	if !block {
		return nil
	}
	f.mu.Unlock()
	<-ctx.Done()
	f.mu.Lock()
	return ctx.Err()
}

func (f *fakeStore) deadlinesSnapshot(call string) []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Duration(nil), f.deadlines[call]...)
}

func (f *fakeStore) TryLeadership(ctx context.Context, ttl time.Duration) (store.Leadership, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tryLeaderCalls++
	f.ttls = append(f.ttls, ttl)
	if err := f.hang(ctx, "try", f.tryHangs); err != nil {
		return nil, err
	}
	if f.leaderHeld {
		return nil, store.ErrNotLeader
	}
	if f.tryLeaderErr != nil {
		return nil, f.tryLeaderErr
	}
	if f.termLimit > 0 && f.termsStarted >= f.termLimit {
		return nil, store.ErrNotLeader
	}
	f.leaderHeld = true
	f.termsStarted++
	return &fakeLeadership{f: f}, nil
}

func (f *fakeStore) DueSchedules(ctx context.Context, limit int) ([]store.CronSchedule, time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dueCalls = append(f.dueCalls, limit)
	f.events = append(f.events, "due")
	if err := f.hang(ctx, "due", f.dueHangs); err != nil {
		return nil, time.Time{}, err
	}

	if f.dueErrOnce != nil {
		err := f.dueErrOnce
		f.dueErrOnce = nil
		return nil, time.Time{}, err
	}
	if len(f.dueScript) == 0 {
		return nil, time.Time{}, nil
	}
	resp := f.dueScript[0]
	if len(f.dueScript) > 1 {
		f.dueScript = f.dueScript[1:]
	}
	out := append([]store.CronSchedule(nil), resp.schedules...)
	return out, resp.dbNow, nil
}

func (f *fakeStore) AdvanceSchedule(_ context.Context, name string, from, to time.Time) (bool, error) {
	f.mu.Lock()
	hook := f.advanceHook
	f.advanceCalls = append(f.advanceCalls, advanceCall{name, from, to})
	f.mu.Unlock()

	if hook != nil {
		return hook(name, from, to)
	}
	return true, nil
}

func (f *fakeStore) Enqueue(_ context.Context, p store.EnqueueParams) (store.Job, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.enqueued = append(f.enqueued, p)
	if f.enqueueErr != nil {
		return store.Job{}, false, f.enqueueErr
	}

	var key string
	if p.IdempotencyKey != nil {
		key = *p.IdempotencyKey
	}
	if key != "" {
		if existing, ok := f.dedup[p.Queue+"\x00"+key]; ok {
			return existing, false, nil
		}
	}

	id, err := uuid.NewV7()
	if err != nil {
		return store.Job{}, false, err
	}
	job := store.Job{
		ID: id, Queue: p.Queue, Payload: p.Payload, Priority: p.Priority,
		RunAt: p.RunAt, MaxAttempts: p.MaxAttempts, IdempotencyKey: p.IdempotencyKey,
		State: store.StateAvailable,
	}
	if key != "" {
		f.dedup[p.Queue+"\x00"+key] = job
	}
	return job, true, nil
}

func (f *fakeStore) Now(ctx context.Context) (time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nowCalls++
	if err := f.hang(ctx, "now", f.nowHangs); err != nil {
		return time.Time{}, err
	}
	if f.nowErr != nil {
		return time.Time{}, f.nowErr
	}
	return f.now, nil
}

func (f *fakeStore) UpsertSchedule(_ context.Context, spec store.CronScheduleSpec) (store.CronSchedule, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts = append(f.upserts, spec)
	if f.upsertErr != nil {
		return store.CronSchedule{}, f.upsertErr
	}
	f.existing[spec.Name] = true
	return store.CronSchedule{
		Name: spec.Name, Queue: spec.Queue, Payload: spec.Payload,
		CronExpr: spec.CronExpr, Timezone: spec.Timezone, Enabled: spec.Enabled,
		Priority: spec.Priority, MaxAttempts: spec.MaxAttempts, NextRunAt: spec.NextRunAt,
	}, nil
}

func (f *fakeStore) DeleteSchedulesExcept(_ context.Context, keep []string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes = append(f.deletes, append([]string(nil), keep...))
	kept := map[string]bool{}
	for _, name := range keep {
		kept[name] = true
	}
	removed := 0
	for name := range f.existing {
		if !kept[name] {
			delete(f.existing, name)
			removed++
		}
	}
	return removed, nil
}

func (f *fakeStore) dueCallsSnapshot() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int(nil), f.dueCalls...)
}

func (f *fakeStore) advanceCallsSnapshot() []advanceCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]advanceCall(nil), f.advanceCalls...)
}

func (f *fakeStore) enqueuedSnapshot() []store.EnqueueParams {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]store.EnqueueParams(nil), f.enqueued...)
}

func (f *fakeStore) eventsSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.events...)
}

func (f *fakeStore) upsertsSnapshot() []store.CronScheduleSpec {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]store.CronScheduleSpec(nil), f.upserts...)
}

func (f *fakeStore) deletesSnapshot() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]string, len(f.deletes))
	for i, d := range f.deletes {
		out[i] = append([]string(nil), d...)
	}
	return out
}

func (f *fakeStore) existingSnapshot() map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]bool, len(f.existing))
	for k, v := range f.existing {
		out[k] = v
	}
	return out
}

func (f *fakeStore) nowCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nowCalls
}

func (f *fakeStore) releaseCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.releases
}

func (f *fakeStore) ttlsSnapshot() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Duration(nil), f.ttls...)
}

func (f *fakeStore) termsStartedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.termsStarted
}

func (f *fakeStore) tryLeaderCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tryLeaderCalls
}

// fakeLeadership reports Check and Release back to its fakeStore.
type fakeLeadership struct {
	f *fakeStore

	mu       sync.Mutex
	released bool
}

func (l *fakeLeadership) Check(ctx context.Context) error {
	l.f.mu.Lock()
	defer l.f.mu.Unlock()
	l.f.checks++
	l.f.events = append(l.f.events, "check")
	if err := l.f.hang(ctx, "check", l.f.checkHangsFrom > 0 && l.f.checks >= l.f.checkHangsFrom); err != nil {
		return err
	}
	if l.f.checkErr != nil {
		return l.f.checkErr
	}
	if l.f.checkFailAfter > 0 && len(l.f.dueCalls) >= l.f.checkFailAfter {
		return store.ErrNotLeader
	}
	return nil
}

func (l *fakeLeadership) Release(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true

	l.f.mu.Lock()
	_ = l.f.hang(ctx, "release", false)
	l.f.leaderHeld = false
	l.f.releases++
	l.f.mu.Unlock()
	return nil
}

// syncBuffer is a concurrency-safe io.Writer for capturing slog output.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// run is a background Scheduler.Run. done is close-only so cleanup and wait
// can both receive from it.
type run struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func runScheduler(t *testing.T, s *Scheduler) *run {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &run{cancel: cancel, done: make(chan struct{})}

	t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
		case <-time.After(barrier):
			t.Error("Run did not return after its context was cancelled")
		}
	})

	go func() {
		defer close(r.done)
		r.err = s.Run(ctx)
	}()
	return r
}

func (r *run) stop() { r.cancel() }

func (r *run) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-r.done:
		return r.err
	case <-time.After(barrier):
		t.Fatal("Run did not return within the barrier")
		return nil
	}
}

func (r *run) stopAndWait(t *testing.T) error {
	t.Helper()
	r.stop()
	return r.wait(t)
}

func requireEventually(t *testing.T, condition func() bool, msg string) {
	t.Helper()
	require.Eventually(t, condition, barrier, 2*time.Millisecond, msg)
}
