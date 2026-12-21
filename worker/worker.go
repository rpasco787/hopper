// Package worker is hopper's worker SDK. A worker holds one LeaseJobs stream,
// runs a bounded number of handlers, heartbeats their leases, and confirms
// outcomes. It speaks only gRPC and imports nothing from internal/.
//
// Delivery is at least once (docs/semantics.md §1): handlers must be
// idempotent, keyed on Job.ID or a business key in the payload.
//
// Typical use:
//
//	w := worker.New("127.0.0.1:9090", worker.Options{Concurrency: 16})
//	w.Handle("email", sendEmail)
//	if err := w.Run(ctx); err != nil {
//		log.Fatal(err)
//	}
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
)

const (
	defaultConcurrency     = 8
	defaultShutdownTimeout = 30 * time.Second
	// maxConcurrency is a sanity bound, not a tuned limit.
	maxConcurrency = 1 << 16
)

// HandlerFunc runs one job. Returning nil acks it; an error nacks it, with the
// sanitized text stored in last_error.
//
// The context is cancelled on lease loss, job cancellation, or the forced
// shutdown deadline; context.Cause tells which (ErrLeaseLost, ErrLeaseExpired,
// ErrJobCancelled, ErrShuttingDown). A handler that ignores cancellation keeps
// running while the job is redelivered elsewhere.
type HandlerFunc func(context.Context, Job) error

// Options configures a Worker. Every field is optional; zero takes a default.
type Options struct {
	// ID is recorded as leased_by, for observability. Empty takes hostname-pid.
	ID string
	// Concurrency is the most handlers run at once, and the credit advertised.
	// Zero takes 8.
	Concurrency int
	// LeaseDuration is the lease to request. Zero lets the broker choose.
	LeaseDuration time.Duration
	// ShutdownTimeout bounds the whole drain (teardown, handlers,
	// confirmations). Zero takes 30s. Keep it inside the deployment's grace
	// period.
	ShutdownTimeout time.Duration
	// Logger receives lifecycle and per-delivery events. Nil takes slog.Default.
	Logger *slog.Logger
	// Observer receives handler lifecycle events; see Observer. Nil observes
	// nothing.
	Observer Observer
	// DialOptions are appended after the SDK's defaults, so passing
	// grpc.WithTransportCredentials replaces the plaintext default.
	DialOptions []grpc.DialOption
	// checkEveryDelivery makes every delivery take the ownership check; for
	// tests.
	checkEveryDelivery bool
}

// Worker runs handlers against the brokers its target resolves to. Create it
// with New, register handlers, then call Run once.
type Worker struct {
	target string
	opts   Options
	log    *slog.Logger

	// handlers is written only by Handle; started makes a late Handle panic.
	handlers map[string]HandlerFunc
	started  atomic.Bool

	// runner is a field so tests can replace execution.
	runner deliveryRunner

	// healthySession is how long a stream must stay up to count as routine.
	healthySession time.Duration
}

// New creates a Worker. It does no network work; the connection is made by Run.
func New(target string, opts Options) *Worker {
	if opts.Concurrency == 0 {
		opts.Concurrency = defaultConcurrency
	}
	if opts.ShutdownTimeout == 0 {
		opts.ShutdownTimeout = defaultShutdownTimeout
	}
	if opts.ID == "" {
		opts.ID = defaultID()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Observer == nil {
		opts.Observer = nopObserver{}
	}
	// Negatives are left for Run to reject, not silently corrected.
	w := &Worker{
		target:   target,
		opts:     opts,
		log:      opts.Logger.With("worker_id", opts.ID),
		handlers: make(map[string]HandlerFunc),

		healthySession: backoffCap,
	}
	w.runner = w.execute
	return w
}

// Handle registers a handler for a queue and returns the Worker for chaining.
// It is setup-only: call it before Run from one goroutine. It panics if called
// after Run, or on an empty queue, nil handler, or duplicate queue.
func (w *Worker) Handle(queue string, h HandlerFunc) *Worker {
	if w.started.Load() {
		panic("worker: Handle called after Run; registration is setup-only")
	}
	if queue == "" {
		panic("worker: Handle called with an empty queue")
	}
	if h == nil {
		panic(fmt.Sprintf("worker: Handle called with a nil handler for queue %q", queue))
	}
	if _, dup := w.handlers[queue]; dup {
		panic(fmt.Sprintf("worker: queue %q already has a handler", queue))
	}
	w.handlers[queue] = h
	return w
}

// queues returns the registered queues, sorted.
func (w *Worker) queues() []string {
	return slices.Sorted(maps.Keys(w.handlers))
}

// Run consumes jobs until ctx is cancelled or a permanent failure stops it.
// Cancelling ctx drains: running handlers and confirmations get
// ShutdownTimeout to finish. Run returns nil if the drain completed, or an
// error wrapping ErrAbandoned if it did not. A second call returns an error.
func (w *Worker) Run(ctx context.Context) error {
	if !w.started.CompareAndSwap(false, true) {
		return errors.New("worker: Run has already been called")
	}
	if err := w.validate(); err != nil {
		return err
	}
	return w.consume(ctx)
}

// validate rejects bad configuration before any network work.
func (w *Worker) validate() error {
	if w.target == "" {
		return errors.New("worker: a broker target is required")
	}
	if len(w.handlers) == 0 {
		return ErrNoHandlers
	}
	if w.opts.Concurrency < 0 {
		return fmt.Errorf("worker: concurrency %d must not be negative", w.opts.Concurrency)
	}
	if w.opts.Concurrency > maxConcurrency {
		return fmt.Errorf("worker: concurrency %d exceeds the maximum of %d", w.opts.Concurrency, maxConcurrency)
	}
	if w.opts.LeaseDuration < 0 {
		return fmt.Errorf("worker: lease duration %s must not be negative", w.opts.LeaseDuration)
	}
	if w.opts.ShutdownTimeout < 0 {
		return fmt.Errorf("worker: shutdown timeout %s must not be negative", w.opts.ShutdownTimeout)
	}
	return nil
}

// consume dials, holds a lease stream, and drains on the way out. The
// lifecycle exists before the dial so a cancel there still gets a bounded
// shutdown.
func (w *Worker) consume(ctx context.Context) error {
	lc := newLifecycle(ctx, w.opts.ShutdownTimeout, w.log)
	defer lc.stop()

	conn, err := w.dial()
	if err != nil {
		lc.beginDrain("dial failed")
		return errors.Join(err, lc.await())
	}
	defer conn.Close()

	var sessionErr error
	rpc := hopperv1.NewHopperServiceClient(conn)
	pool := newCapacity(w.opts.Concurrency, w.log)
	b := newBackoff()
	for !lc.isDraining() {
		s := &session{w: w, lc: lc, rpc: rpc, pool: pool, log: w.log}
		opened := time.Now()
		err := s.run()
		if lc.isDraining() {
			break
		}
		if permanentStreamError(err) {
			sessionErr = err
			break
		}
		// A healthy stream resets the backoff; the broker ends every stream
		// at max age, which would otherwise climb it to the cap.
		healthy := time.Since(opened) >= w.healthySession
		if healthy || s.deliveryCount() > 0 {
			b.reset()
		}
		switch {
		case healthy && status.Code(err) == codes.Unavailable:
			w.log.Info("lease stream failed; reconnecting", "err", err)
		case err != nil:
			w.log.Warn("lease stream failed; reconnecting", "err", err)
		default:
			w.log.Warn("lease stream closed; reconnecting")
		}

		delay := b.next()
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-lc.drainSignal:
			timer.Stop()
		case <-lc.forceCtx.Done():
			timer.Stop()
		}
	}
	if lc.isDraining() && sessionErr == nil {
		w.log.Info("not opening another lease stream; the worker is draining")
	}

	lc.beginDrain("lease stream ended")
	// Keep both: why the worker stopped, and what it abandoned.
	return errors.Join(sessionErr, lc.await())
}

// permanentStreamError reports a config/auth rejection, as opposed to a
// transport interruption. Not UNAVAILABLE: the broker sends it while draining.
func permanentStreamError(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.Unimplemented, codes.PermissionDenied, codes.Unauthenticated:
		return true
	default:
		return false
	}
}

// serviceConfig and keepaliveParams match client/client.go; keep in step.
// round_robin rebalances streams across brokers after a restart; keepalive
// detects a vanished broker in ~15s.
const serviceConfig = `{"loadBalancingConfig":[{"round_robin":{}}]}`

var keepaliveParams = keepalive.ClientParameters{
	Time:                10 * time.Second,
	Timeout:             5 * time.Second,
	PermitWithoutStream: true,
}

// dial applies SDK defaults first and caller options after, so the caller's
// credentials or service config replace ours (same as client.Dial).
func (w *Worker) dial() (*grpc.ClientConn, error) {
	base := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithKeepaliveParams(keepaliveParams),
	}
	conn, err := grpc.NewClient(w.target, append(base, w.opts.DialOptions...)...)
	if err != nil {
		return nil, fmt.Errorf("worker: dial %s: %w", w.target, err)
	}
	return conn, nil
}

// defaultID returns hostname-pid; a failed hostname lookup is not fatal.
func defaultID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}
