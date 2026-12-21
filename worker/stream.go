package worker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
)

// errOverDelivery ends a stream that sent more jobs than it had credit for.
// The excess job is not started: running it would exceed Concurrency.
var errOverDelivery = errors.New("worker: the broker exceeded the credit it was given")

// errStreamClosed is the cause recorded when a stream ended without a failure.
var errStreamClosed = errors.New("worker: lease stream closed")

// capacity is the worker's fixed pool of concurrency tokens. Invariant:
//
//	free tokens + credit outstanding on the stream + active deliveries = Concurrency
//
// A delivery holds its token through validation, handler and confirmation,
// including a handler that ignored cancellation, until it returns.
type capacity struct {
	free chan struct{}
	size int
	log  *slog.Logger
}

func newCapacity(n int, log *slog.Logger) *capacity {
	c := &capacity{free: make(chan struct{}, n), size: n, log: log}
	for range n {
		c.free <- struct{}{}
	}
	return c
}

// takeAll claims every currently free token without blocking.
func (c *capacity) takeAll() int {
	n := 0
	for {
		select {
		case <-c.free:
			n++
		default:
			return n
		}
	}
}

// release returns one token. An over-release is an SDK bug: logged and
// dropped rather than raising the concurrency ceiling.
func (c *capacity) release() {
	select {
	case c.free <- struct{}{}:
	default:
		c.log.Error("worker: released more capacity than exists; this is an SDK bug", "concurrency", c.size)
	}
}

// delivery is one validated job off the stream.
type delivery struct {
	job     Job
	leaseID uuid.UUID
	// grant is lease_expires - leased_at (DB clock, skew-free), not the time
	// remaining at receipt.
	grant time.Duration
	// receivedAt is the local monotonic receipt time.
	receivedAt time.Time
	// creditSentAt is when the matched credit was sent; zero if never sent.
	creditSentAt time.Time
	// handler is nil when no handler is registered; the job is nacked unstarted.
	handler HandlerFunc
}

// acquisitionBudget is the deadline for proving lease ownership. It is fixed
// at receipt so a slow broker cannot extend it.
func (d *delivery) acquisitionBudget() time.Time {
	return d.receivedAt.Add(d.grant - safetyMargin(d.grant))
}

// deliveryRunner owns a delivery from dispatch to completion.
type deliveryRunner func(lc *lifecycle, wk *work, rpc hopperv1.HopperServiceClient, d *delivery)

// creditSend is n units of credit and the instant just before their Send;
// zero for units reserved but never sent.
type creditSend struct {
	at time.Time
	n  int
}

// session is one lease stream and its accounting. Deliveries from an old
// session keep running and keep their tokens.
type session struct {
	w    *Worker
	lc   *lifecycle
	rpc  hopperv1.HopperServiceClient
	pool *capacity
	log  *slog.Logger

	stream hopperv1.HopperService_LeaseJobsClient

	mu sync.Mutex
	// outstanding is credit the broker may still spend. Incremented before a
	// Send, so a delivery racing that Send is already accounted for.
	outstanding int
	delivered   int
	reconciled  bool
	// sends holds unmatched credit, oldest first; it always totals outstanding.
	sends []creditSend
}

// run holds one stream until it ends, then returns the reason.
func (s *session) run() error {
	// Derived from forceCtx so the shutdown deadline reaches the transport.
	streamCtx, cancel := context.WithCancelCause(s.lc.forceCtx)
	defer cancel(errStreamClosed)

	stream, err := s.rpc.LeaseJobs(streamCtx)
	if err != nil {
		return s.fail(fmt.Errorf("worker: open lease stream: %w", err))
	}
	s.stream = stream

	// Advertise only what is free: after a reconnect, handlers from the
	// previous stream still hold tokens.
	initial := s.pool.takeAll()
	s.reserve(initial, time.Now())
	sub := &hopperv1.Subscription{
		Queues:   s.w.queues(),
		WorkerId: s.w.opts.ID,
		Credit:   uint32(initial),
	}
	if s.w.opts.LeaseDuration > 0 {
		sub.LeaseDuration = durationpb.New(s.w.opts.LeaseDuration)
	}
	if err := stream.Send(&hopperv1.LeaseJobsRequest{
		Msg: &hopperv1.LeaseJobsRequest_Subscribe{Subscribe: sub},
	}); err != nil {
		// No reader yet, so return the reservation here (reconcile is idempotent).
		s.reconcile()
		return s.fail(fmt.Errorf("worker: subscribe: %w", err))
	}
	s.log.Info("lease stream opened", "queues", sub.GetQueues(), "credit", initial)

	// The first side to stop names the cause and unblocks the other.
	readDone := make(chan error, 1)
	go func() {
		err := s.read()
		cancel(cmp.Or(err, errStreamClosed))
		readDone <- err
	}()

	if err := s.write(streamCtx); err != nil {
		cancel(err)
	}
	// A broker that ignores the half-close is bounded by the shutdown deadline.
	<-readDone
	s.reconcile()
	s.log.Info("lease stream closed", "delivered", s.deliveryCount())

	cause := context.Cause(streamCtx)
	if errors.Is(cause, errStreamClosed) {
		return nil
	}
	return s.fail(cause)
}

// fail reports err unless the SDK's own forced shutdown caused it; the
// abandonment error already describes that case.
func (s *session) fail(err error) error {
	if s.lc.forceCtx.Err() != nil {
		s.log.Debug("lease stream ended by forced shutdown", "cause", err)
		return nil
	}
	return err
}

// read consumes deliveries until the stream ends.
func (s *session) read() error {
	for {
		resp, err := s.stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("worker: lease stream: %w", err)
		}
		if err := s.accept(resp.GetJob()); err != nil {
			return err
		}
	}
}

// accept turns one message into a running delivery. It makes no network call,
// so the reader stays free to see the next message.
func (s *session) accept(p *hopperv1.Job) error {
	sentAt, ok := s.spend()
	if !ok {
		return fmt.Errorf("%w: job %q arrived with no credit outstanding", errOverDelivery, p.GetId())
	}
	d, err := parseDelivery(p)
	if err != nil {
		// A malformed message has no trustworthy id/lease to nack.
		s.log.Error("discarding a malformed delivery", "err", err,
			"job_id", p.GetId(), "lease_id", p.GetLeaseId())
		s.pool.release()
		return nil
	}
	d.creditSentAt = sentAt
	d.handler = s.w.handlers[d.job.Queue]
	s.dispatch(d)
	return nil
}

// dispatch runs a delivery on its own goroutine, so a slow broker cannot
// stall the reader.
func (s *session) dispatch(d *delivery) {
	wk := s.lc.begin()
	go func() {
		// Release the token before wk.end, so a drained worker is never short a
		// slot.
		defer wk.end()
		defer s.pool.release()
		s.w.runner(s.lc, wk, s.rpc, d)
	}()
}

// write is the sole owner of Send and the half-close.
func (s *session) write(ctx context.Context) error {
	for {
		taken := 0
		select {
		case <-s.pool.free:
			taken = 1
		case <-s.lc.drainSignal:
			return s.halfClose()
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		taken += s.pool.takeAll()

		// Recheck drain: tokens freed as the caller cancels must not buy work.
		select {
		case <-s.lc.drainSignal:
			s.reserve(taken, time.Time{}) // never sent
			return s.halfClose()
		default:
		}

		// Reserve before Send; on failure teardown's reconcile refunds.
		s.reserve(taken, time.Now())
		if err := s.stream.Send(&hopperv1.LeaseJobsRequest{
			Msg: &hopperv1.LeaseJobsRequest_Credit{Credit: uint32(taken)},
		}); err != nil {
			return fmt.Errorf("worker: send credit: %w", err)
		}
	}
}

func (s *session) halfClose() error {
	if err := s.stream.CloseSend(); err != nil {
		return fmt.Errorf("worker: half-close lease stream: %w", err)
	}
	return nil
}

// reserve adds n units of outstanding credit. at is taken just before the
// Send (never later than the broker's receipt); zero for units never sent.
func (s *session) reserve(n int, at time.Time) {
	if n == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outstanding += n
	s.sends = append(s.sends, creditSend{at: at, n: n})
}

// spend charges one delivery to the oldest unmatched credit and returns that
// unit's send instant.
func (s *session) spend() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.outstanding == 0 {
		return time.Time{}, false
	}
	s.outstanding--
	s.delivered++
	head := &s.sends[0]
	at := head.at
	if head.n--; head.n == 0 {
		s.sends = s.sends[1:]
	}
	return at, true
}

func (s *session) deliveryCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.delivered
}

// reconcile returns unspent credit to the pool, once, after reader and writer
// have stopped; earlier, a delivery could still arrive against it.
func (s *session) reconcile() {
	s.mu.Lock()
	if s.reconciled {
		s.mu.Unlock()
		return
	}
	s.reconciled = true
	n := s.outstanding
	s.outstanding = 0
	s.sends = nil
	s.mu.Unlock()

	for range n {
		s.pool.release()
	}
}

// parseDelivery validates a leased job. Missing fields are errors, never
// defaulted.
func parseDelivery(p *hopperv1.Job) (*delivery, error) {
	if p == nil {
		return nil, errors.New("the message carried no job")
	}
	id, err := uuid.Parse(p.GetId())
	if err != nil {
		return nil, fmt.Errorf("job id %q: %w", p.GetId(), err)
	}
	if p.GetQueue() == "" {
		return nil, fmt.Errorf("job %s has no queue", id)
	}
	if p.GetState() != hopperv1.JobState_JOB_STATE_LEASED {
		return nil, fmt.Errorf("job %s arrived in state %s, not leased", id, p.GetState())
	}
	if p.LeaseId == nil {
		return nil, fmt.Errorf("job %s has no lease id", id)
	}
	leaseID, err := uuid.Parse(p.GetLeaseId())
	if err != nil {
		return nil, fmt.Errorf("job %s lease id %q: %w", id, p.GetLeaseId(), err)
	}
	if leaseID == uuid.Nil {
		return nil, fmt.Errorf("job %s has the nil lease id", id)
	}
	leasedAt, err := instant("leased_at", p.GetLeasedAt())
	if err != nil {
		return nil, fmt.Errorf("job %s: %w", id, err)
	}
	expires, err := instant("lease_expires", p.GetLeaseExpires())
	if err != nil {
		return nil, fmt.Errorf("job %s: %w", id, err)
	}
	grant := expires.Sub(leasedAt)
	if grant <= 0 {
		return nil, fmt.Errorf("job %s has a lease of %s", id, grant)
	}
	createdAt, err := instant("created_at", p.GetCreatedAt())
	if err != nil {
		return nil, fmt.Errorf("job %s: %w", id, err)
	}
	// attempts is incremented at lease time; max_attempts is never stored as 0.
	if p.GetAttempts() < 1 {
		return nil, fmt.Errorf("job %s reports attempt %d", id, p.GetAttempts())
	}
	if p.GetMaxAttempts() < 1 {
		return nil, fmt.Errorf("job %s reports max attempts %d", id, p.GetMaxAttempts())
	}

	return &delivery{
		job: Job{
			ID:          id,
			Queue:       p.GetQueue(),
			Payload:     json.RawMessage(p.GetPayload()),
			Attempt:     p.GetAttempts(),
			MaxAttempts: p.GetMaxAttempts(),
			EnqueuedAt:  createdAt,
		},
		leaseID:    leaseID,
		grant:      grant,
		receivedAt: time.Now(),
	}, nil
}

func instant(field string, ts *timestamppb.Timestamp) (time.Time, error) {
	if ts == nil {
		return time.Time{}, fmt.Errorf("%s is absent", field)
	}
	if err := ts.CheckValid(); err != nil {
		return time.Time{}, fmt.Errorf("%s is invalid: %w", field, err)
	}
	return ts.AsTime(), nil
}
