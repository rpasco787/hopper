package broker

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/rpasco787/hopper/internal/store"
)

// fakeStore is a store.Store whose methods are supplied per test. The embedded
// interface is nil, so any method a test did not script panics when called.
type fakeStore struct {
	store.Store

	enqueueFn  func(context.Context, store.EnqueueParams) (store.Job, bool, error)
	getJobFn   func(context.Context, uuid.UUID) (store.Job, error)
	cancelFn   func(context.Context, uuid.UUID) (store.Job, error)
	ackFn      func(context.Context, uuid.UUID, uuid.UUID) error
	nackFn     func(context.Context, uuid.UUID, uuid.UUID, string) error
	extendFn   func(context.Context, uuid.UUID, uuid.UUID, time.Duration) error
	leaseFn    func(context.Context, []string, int, time.Duration, string) ([]store.Job, error)
	listJobsFn func(context.Context, string, []store.State, int, *uuid.UUID) ([]store.Job, error)
}

func (f *fakeStore) Enqueue(ctx context.Context, p store.EnqueueParams) (store.Job, bool, error) {
	return f.enqueueFn(ctx, p)
}
func (f *fakeStore) GetJob(ctx context.Context, id uuid.UUID) (store.Job, error) {
	return f.getJobFn(ctx, id)
}
func (f *fakeStore) ListJobs(ctx context.Context, queue string, states []store.State, limit int, after *uuid.UUID) ([]store.Job, error) {
	return f.listJobsFn(ctx, queue, states, limit, after)
}
func (f *fakeStore) Cancel(ctx context.Context, id uuid.UUID) (store.Job, error) {
	return f.cancelFn(ctx, id)
}
func (f *fakeStore) Ack(ctx context.Context, id, leaseID uuid.UUID) error {
	return f.ackFn(ctx, id, leaseID)
}
func (f *fakeStore) Nack(ctx context.Context, id, leaseID uuid.UUID, msg string) error {
	return f.nackFn(ctx, id, leaseID, msg)
}
func (f *fakeStore) ExtendLease(ctx context.Context, id, leaseID uuid.UUID, d time.Duration) error {
	return f.extendFn(ctx, id, leaseID, d)
}
func (f *fakeStore) Lease(ctx context.Context, queues []string, n int, d time.Duration, worker string) ([]store.Job, error) {
	return f.leaseFn(ctx, queues, n, d, worker)
}

func sampleJob(queue string) store.Job {
	now := time.Now().UTC().Truncate(time.Microsecond)
	return store.Job{
		ID:          uuid.New(),
		Queue:       queue,
		Payload:     []byte(`{"n":1}`),
		State:       store.StateAvailable,
		Priority:    0,
		RunAt:       now,
		MaxAttempts: 5,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}
