package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
)

const (
	// leaseSafetyMargin is scheduling slack subtracted from each grant; handler idempotency
	// covers longer pauses.
	leaseSafetyMargin = 500 * time.Millisecond

	// acquisitionRPCTimeout bounds one ownership-validation attempt.
	acquisitionRPCTimeout = 5 * time.Second
)

// safetyMargin scales the margin down for short grants.
func safetyMargin(grant time.Duration) time.Duration {
	return min(leaseSafetyMargin, grant/10)
}

// deadlineFrom counts from when the request was sent, so it never overestimates.
func deadlineFrom(sent time.Time, granted time.Duration) time.Time {
	return sent.Add(granted - safetyMargin(granted))
}

// lease is the SDK's conservative view of ownership; the store guards with (id, lease_id).
type lease struct {
	mu       sync.Mutex
	deadline time.Time
	// cause is nil while live; once set it never clears.
	cause error
}

// establish records the deadline won by a successful acquisition.
func (l *lease) establish(deadline time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cause == nil {
		l.deadline = deadline
	}
}

// extend moves the deadline forward. False means terminal or too late; see live().
func (l *lease) extend(deadline, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cause != nil {
		return false
	}
	if !now.Before(l.deadline) {
		// Already expired locally; a renewal cannot revive it.
		l.cause = ErrLeaseExpired
		return false
	}
	if !now.Before(deadline) {
		// Too late to use; keep the older, still-live deadline.
		return false
	}
	l.deadline = deadline
	return true
}

// expireIfPast expires the lease only if the current deadline has passed, so
// a stale timer cannot expire a renewed lease.
func (l *lease) expireIfPast(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cause != nil || now.Before(l.deadline) {
		return false
	}
	l.cause = ErrLeaseExpired
	return true
}

// lose marks the lease terminal for a reason the broker gave us.
func (l *lease) lose(cause error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cause != nil {
		return false
	}
	l.cause = cause
	return true
}

func (l *lease) state() (time.Time, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deadline, l.cause
}

func (l *lease) live() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.cause == nil
}

// heartbeat proves ownership before the handler starts, renews while it runs, and
// expires locally.
type heartbeat struct {
	rpc hopperv1.HopperServiceClient
	log *slog.Logger

	jobID   uuid.UUID
	leaseID uuid.UUID
	// grant is what the broker actually gave; may differ from Options.LeaseDuration.
	grant time.Duration
	lease lease

	// ctx bounds every heartbeat RPC; cancelling it makes stop prompt.
	ctx    context.Context
	cancel context.CancelFunc

	// onLost cancels the handler's context with the cause.
	onLost func(error)

	// stopping marks our own cancellation so it isn't read as a broker rejection.
	stopping atomic.Bool
	stopOnce sync.Once
	lostOnce sync.Once
	stopped  chan struct{}
	wg       sync.WaitGroup
}

func newHeartbeat(parent context.Context, rpc hopperv1.HopperServiceClient, log *slog.Logger,
	d *delivery, onLost func(error)) *heartbeat {
	ctx, cancel := context.WithCancel(parent)
	return &heartbeat{
		rpc:     rpc,
		log:     log.With("job_id", d.job.ID, "lease_id", d.leaseID, "queue", d.job.Queue),
		jobID:   d.job.ID,
		leaseID: d.leaseID,
		grant:   d.grant,
		ctx:     ctx,
		cancel:  cancel,
		onLost:  onLost,
		stopped: make(chan struct{}),
	}
}

func (h *heartbeat) request() *hopperv1.HeartbeatRequest {
	// Pin renewals to the grant so a rolling config change can't shorten the lease.
	return &hopperv1.HeartbeatRequest{
		Id: h.jobID.String(), LeaseId: h.leaseID.String(),
		LeaseDuration: durationpb.New(h.grant),
	}
}

func (h *heartbeat) notifyLost(cause error) {
	h.lostOnce.Do(func() { h.onLost(cause) })
}

// acquire proves the lease is still ours for deliveries the start rule can't vouch for
// (docs/design/credit-anchored-freshness.md). The budget only bounds waiting.
func (h *heartbeat) acquire(budget time.Time) error {
	err := h.attemptAcquire(budget)
	if err != nil {
		// Failures are terminal so "never proven" can't pass as "ours".
		h.lease.lose(err)
	}
	return err
}

func (h *heartbeat) attemptAcquire(budget time.Time) error {
	b := newBackoff()
	for attempt := 1; ; attempt++ {
		sent := time.Now()
		if !sent.Before(budget) {
			return fmt.Errorf("worker: job %s: lease acquisition exhausted its budget after %d attempts: %w",
				h.jobID, attempt-1, ErrLeaseExpired)
		}

		ctx, cancel := context.WithDeadline(h.ctx, earlier(sent.Add(acquisitionRPCTimeout), budget))
		_, err := h.rpc.Heartbeat(ctx, h.request())
		cancel()

		if err == nil {
			deadline := deadlineFrom(sent, h.grant)
			if !time.Now().Before(deadline) {
				// The round trip consumed the grant.
				return fmt.Errorf("worker: job %s: the lease was spent before acquisition returned: %w",
					h.jobID, ErrLeaseExpired)
			}
			h.lease.establish(deadline)
			return nil
		}
		if h.ctx.Err() != nil {
			return fmt.Errorf("worker: job %s: lease acquisition stopped: %w", h.jobID, context.Cause(h.ctx))
		}

		cause, retry := classifyHeartbeat(err)
		if !retry {
			return cause
		}
		if !wait(h.ctx, b.next(), budget) {
			return fmt.Errorf("worker: job %s: lease acquisition exhausted its budget after %d attempts: %w",
				h.jobID, attempt, ErrLeaseExpired)
		}
	}
}

// start runs renewal and expiry on separate goroutines so expiry fires while a renewal is stuck.
func (h *heartbeat) start() {
	h.wg.Add(2)
	go h.monitor()
	go h.renew()
}

// stop ends renewal and monitoring and joins both goroutines. Idempotent.
func (h *heartbeat) stop() {
	h.stopOnce.Do(func() {
		h.stopping.Store(true)
		close(h.stopped)
		h.cancel()
	})
	h.wg.Wait()
}

// monitor owns expiry timing, re-reading the deadline on every wakeup.
func (h *heartbeat) monitor() {
	defer h.wg.Done()
	for {
		deadline, cause := h.lease.state()
		if cause != nil {
			return
		}
		timer := time.NewTimer(time.Until(deadline))
		select {
		case <-timer.C:
			if h.lease.expireIfPast(time.Now()) {
				h.log.Warn("lease expired locally; cancelling the handler",
					"deadline", deadline.Format(time.RFC3339Nano))
				h.notifyLost(ErrLeaseExpired)
				return
			}
		case <-h.stopped:
			timer.Stop()
			return
		case <-h.ctx.Done():
			timer.Stop()
			return
		}
		timer.Stop()
	}
}

// renew extends the lease every third of the grant. No minimum interval: a
// floor could exceed a short lease's whole life.
func (h *heartbeat) renew() {
	defer h.wg.Done()
	interval := max(h.grant/3, time.Nanosecond)

	for {
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-h.stopped:
			timer.Stop()
			return
		case <-h.ctx.Done():
			timer.Stop()
			return
		}
		timer.Stop()

		deadline, cause := h.lease.state()
		if cause != nil {
			h.notifyLost(cause)
			return
		}
		if now := time.Now(); !now.Before(deadline) {
			h.lease.expireIfPast(now)
			_, cause = h.lease.state()
			h.log.Warn("lease expired locally; cancelling the handler",
				"deadline", deadline.Format(time.RFC3339Nano))
			h.notifyLost(cause)
			return
		}

		sent := time.Now()
		ctx, cancel := context.WithDeadline(h.ctx, earlier(sent.Add(interval), deadline))
		_, err := h.rpc.Heartbeat(ctx, h.request())
		cancel()

		if err != nil {
			if h.stopping.Load() {
				// Our own cancellation; the lease stays live for the Ack.
				return
			}
			cause, retry := classifyHeartbeat(err)
			if retry {
				now := time.Now()
				if now.Before(deadline) && h.lease.live() {
					continue
				}
				h.lease.expireIfPast(now)
				_, cause = h.lease.state()
				if cause == nil {
					cause = ErrLeaseExpired
					h.lease.lose(cause)
				}
				h.notifyLost(cause)
				return
			}
			if h.lease.lose(cause) {
				h.log.Warn("heartbeat rejected; cancelling the handler", "err", err)
			}
			_, cause = h.lease.state()
			h.notifyLost(cause)
			return
		}

		if !h.lease.extend(deadlineFrom(sent, h.grant), time.Now()) {
			_, cause := h.lease.state()
			if cause == nil {
				// Too late to use, but the older deadline stands; retry.
				continue
			}
			h.log.Warn("lease expired while applying a renewal; cancelling the handler",
				"err", cause)
			h.notifyLost(cause)
			return
		}
	}
}

// classifyHeartbeat maps a Heartbeat failure to a cause and whether to retry.
// FAILED_PRECONDITION means the job was cancelled. Only network errors are
// retried; anything else, INTERNAL included, stops the work.
func classifyHeartbeat(err error) (cause error, retry bool) {
	switch status.Code(err) {
	case codes.Aborted, codes.NotFound:
		return fmt.Errorf("%w: %w", ErrLeaseLost, err), false
	case codes.FailedPrecondition:
		return fmt.Errorf("%w: %w", ErrJobCancelled, err), false
	case codes.Unavailable, codes.DeadlineExceeded:
		return err, true
	default:
		return fmt.Errorf("worker: heartbeat rejected: %w", err), false
	}
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// wait sleeps for d, capped at the budget; false means stop retrying.
func wait(ctx context.Context, d time.Duration, budget time.Time) bool {
	if left := time.Until(budget); d > left {
		d = left
	}
	if d <= 0 {
		return false
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
