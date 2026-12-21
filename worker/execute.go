package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
)

// errDeliveryDone releases a handler context once its delivery is over.
var errDeliveryDone = errors.New("worker: delivery finished")

// errHandlerPanicked marks a recovered panic for the observer. Unexported so a
// handler cannot forge it.
var errHandlerPanicked = errors.New("worker: handler panicked")

// execute owns one delivery from dispatch to confirmation, holding its capacity token.
func (w *Worker) execute(lc *lifecycle, wk *work, rpc hopperv1.HopperServiceClient, d *delivery) {
	log := w.log.With(
		"job_id", d.job.ID, "lease_id", d.leaseID, "queue", d.job.Queue, "attempt", d.job.Attempt)

	// Survives caller cancellation but ends at the shutdown deadline.
	handlerCtx, cancelHandler := context.WithCancelCause(lc.forceCtx)
	defer cancelHandler(errDeliveryDone)

	hb := newHeartbeat(lc.forceCtx, rpc, w.log, d, cancelHandler)
	// Runs on every path, including a failed acquisition.
	defer hb.stop()

	if deadline, fresh := w.startDeadline(d); fresh {
		// A later cancellation is learned at the first renewal or confirmation (docs/semantics.md §10).
		hb.lease.establish(deadline)
	} else if err := hb.acquire(d.acquisitionBudget()); err != nil {
		// Without proven ownership even a Nack is unsafe; let the lease expire.
		log.Warn("lease not confirmed; leaving the job to be redelivered", "err", err)
		return
	}

	c := &confirmer{
		rpc: rpc, log: log, forceCtx: lc.forceCtx,
		lease: &hb.lease, jobID: d.job.ID, leaseID: d.leaseID,
	}

	if d.handler == nil {
		nackUnstarted(wk, c, log, fmt.Sprintf("no handler is registered for queue %q", d.job.Queue))
		return
	}
	// Linearization point against shutdown: lose and the job is returned unstarted.
	if !wk.acceptHandler() {
		nackUnstarted(wk, c, log, "the worker was shutting down; this job was never started")
		return
	}

	hb.start()
	w.opts.Observer.HandlerStarted(d.job.Queue)
	log.Info("job started")
	started := time.Now()
	err := invoke(handlerCtx, d)
	handlerDuration := time.Since(started)
	w.opts.Observer.HandlerFinished(d.job.Queue, handlerStatus(err), handlerDuration)

	// Stop renewal before confirming; cancelling our own heartbeat isn't a rejection.
	hb.stop()
	var message string
	var loggedErr any
	if err != nil {
		message = sanitizeError(err.Error())
		loggedErr = message
	}
	log.Info("handler finished", "err", loggedErr,
		"handler_ms", handlerDuration.Milliseconds(),
		"duration_ms", time.Since(d.receivedAt).Milliseconds())
	wk.confirming()

	if lc.forceCtx.Err() != nil {
		// Already counted as abandoned; don't write after the worker stopped.
		log.Warn("handler returned after the shutdown deadline; not confirming",
			"cause", context.Cause(lc.forceCtx))
		return
	}

	if err == nil {
		outcome, cerr := c.ack()
		logConfirmation(log, "ack", outcome, cerr)
		return
	}
	outcome, cerr := c.nack(message)
	logConfirmation(log, "nack", outcome, cerr)
}

// startDeadline applies the start rule (docs/design/credit-anchored-freshness.md),
// unless a test has pinned the ownership check.
func (w *Worker) startDeadline(d *delivery) (time.Time, bool) {
	if w.opts.checkEveryDelivery {
		return time.Time{}, false
	}
	return freshDeadline(d.creditSentAt, d.receivedAt, d.grant)
}

// nackUnstarted returns a job that never started. The Nack consumes the attempt, so on the
// final attempt the job goes dead without having run.
func nackUnstarted(wk *work, c *confirmer, log *slog.Logger, reason string) {
	wk.confirming()
	log.Info("nacking an unstarted job", "reason", reason)
	outcome, err := c.nack(reason)
	logConfirmation(log, "nack", outcome, err)
}

// invoke runs the handler and turns a panic on this goroutine into an error.
// Panics in goroutines the handler starts still crash the process.
func invoke(ctx context.Context, d *delivery) (err error) {
	defer func() {
		if p := recover(); p != nil {
			// sanitizeError bounds the stack before it reaches the database.
			err = fmt.Errorf("%w: %v\n%s", errHandlerPanicked, p, debug.Stack())
		}
	}()
	return d.handler(ctx, d.job)
}

func handlerStatus(err error) HandlerStatus {
	if err == nil {
		return HandlerOK
	}
	if errors.Is(err, errHandlerPanicked) {
		return HandlerPanic
	}
	return HandlerError
}
