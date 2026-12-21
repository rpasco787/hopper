package broker

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// batchTimeout caps one batch's statement.
const batchTimeout = 10 * time.Second

// batcher is group commit (docs/design/confirmation-batching.md). No timer: a
// call that finds fewer than flights batches running starts one.
type batcher[T any] struct {
	run     func(context.Context, []T) []error
	max     int
	flights int
	timeout time.Duration

	mu      sync.Mutex
	queue   []*waiter[T]
	running int           // flushes started and not yet finished; guarded by mu
	idle    chan struct{} // closed while running is zero; guarded by mu
}

type waiter[T any] struct {
	ctx  context.Context
	item T
	err  error
	done chan struct{} // closed once err is set
}

func newBatcher[T any](max, flights int, run func(context.Context, []T) []error) *batcher[T] {
	idle := make(chan struct{})
	close(idle)
	return &batcher[T]{run: run, max: max, flights: flights, timeout: batchTimeout, idle: idle}
}

// do queues item and returns its result, or ctx's error if the caller leaves
// first. The item may still be applied; confirmations are idempotent (docs/semantics.md §5).
func (b *batcher[T]) do(ctx context.Context, item T) error {
	w := &waiter[T]{ctx: ctx, item: item, done: make(chan struct{})}
	b.mu.Lock()
	b.queue = append(b.queue, w)
	start := b.running < b.flights
	if start {
		if b.running == 0 {
			b.idle = make(chan struct{})
		}
		b.running++
	}
	b.mu.Unlock()
	if start {
		go b.flush()
	}
	select {
	case <-w.done:
		return w.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// wait returns once no flush is running, or with ctx's error.
func (b *batcher[T]) wait(ctx context.Context) error {
	b.mu.Lock()
	idle := b.idle
	b.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *batcher[T]) flush() {
	for {
		batch := b.take()
		if batch == nil {
			return
		}
		errs := b.runBatch(batch)
		for i, w := range batch {
			w.err = errs[i]
			close(w.done)
		}
	}
}

// runBatch's context ends when the last caller leaves, or at timeout.
func (b *batcher[T]) runBatch(batch []*waiter[T]) []error {
	ctx, cancel := context.WithTimeout(context.Background(), b.timeout)
	defer cancel()
	var waiting atomic.Int64
	waiting.Store(int64(len(batch)))
	items := make([]T, len(batch))
	stops := make([]func() bool, len(batch))
	for i, w := range batch {
		items[i] = w.item
		stops[i] = context.AfterFunc(w.ctx, func() {
			if waiting.Add(-1) == 0 {
				cancel()
			}
		})
	}
	errs := b.run(ctx, items)
	for _, stop := range stops {
		stop()
	}
	if len(errs) != len(batch) {
		err := fmt.Errorf("broker: a batch returned %d results for %d items", len(errs), len(batch))
		errs = make([]error, len(batch))
		for i := range errs {
			errs[i] = err
		}
	}
	return errs
}

// take removes up to max waiters, dropping ones whose caller left. Finding
// none, it gives up its slot under the lock do checks, so no call is stranded.
func (b *batcher[T]) take() []*waiter[T] {
	b.mu.Lock()
	defer b.mu.Unlock()
	var batch []*waiter[T]
	n := 0
	for n < len(b.queue) && len(batch) < b.max {
		w := b.queue[n]
		n++
		if err := w.ctx.Err(); err != nil {
			w.err = err
			close(w.done)
			continue
		}
		batch = append(batch, w)
	}
	clear(b.queue[:n])
	b.queue = b.queue[n:]
	if len(batch) == 0 {
		b.running--
		if b.running == 0 {
			close(b.idle)
		}
		return nil
	}
	return batch
}
