package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// lifecycle owns shutdown and the in-flight counts. One deadline, set by the first drain,
// is shared by every shutdown step.
type lifecycle struct {
	log     *slog.Logger
	timeout time.Duration

	// forceCtx keeps the caller's values but not its cancellation; cancelling it forces shutdown.
	forceCtx context.Context
	force    context.CancelCauseFunc

	// drainSignal is closed when drain begins; the stream writer half-closes on it.
	drainSignal chan struct{}
	// drained is closed when the last active delivery finishes during drain.
	drained chan struct{}
	// stopped ends the caller-cancellation watcher when Run returns.
	stopped chan struct{}

	mu             sync.Mutex
	draining       bool
	deadline       time.Time
	active         int
	acquiring      int
	handlers       int
	confirming     int
	intakeFinished bool
	drainedClosed  bool
	stopOnce       sync.Once
	// deadlineSnap is what was in flight at the deadline; abandoned deliveries decrement live counters.
	deadlineFired bool
	deadlineSnap  counts
}

// counts is a consistent snapshot of what is in flight.
type counts struct {
	deliveries, acquiring, handlers, confirming int
}

// newLifecycle installs cancellation handling; call it before dialing.
func newLifecycle(ctx context.Context, timeout time.Duration, log *slog.Logger) *lifecycle {
	forceCtx, force := context.WithCancelCause(context.WithoutCancel(ctx))
	l := &lifecycle{
		log:         log,
		timeout:     timeout,
		forceCtx:    forceCtx,
		force:       force,
		drainSignal: make(chan struct{}),
		drained:     make(chan struct{}),
		stopped:     make(chan struct{}),
	}
	// Drain now if already cancelled, so no stream is opened.
	if ctx.Err() != nil {
		l.beginDrain("caller cancelled")
		return l
	}
	go l.watch(ctx)
	return l
}

func (l *lifecycle) watch(ctx context.Context) {
	select {
	case <-ctx.Done():
		l.beginDrain("caller cancelled")
	case <-l.stopped:
	}
}

// beginDrain starts the drain; only the first call sets the deadline.
func (l *lifecycle) beginDrain(reason string) {
	l.mu.Lock()
	if l.draining {
		l.mu.Unlock()
		return
	}
	l.draining = true
	l.deadline = time.Now().Add(l.timeout)
	snap := l.countsLocked()
	deadline := l.deadline
	l.mu.Unlock()

	close(l.drainSignal)
	// Arm enforcement before logging, so a blocked log can't extend the budget.
	go l.enforceDeadline(deadline)
	// Tests parse this line (test/accounting, test/integration).
	l.log.Info("shutdown started",
		"reason", reason,
		"deadline", deadline.Format(time.RFC3339Nano),
		"timeout", l.timeout.String(),
		"active_deliveries", snap.deliveries,
		"running_handlers", snap.handlers)
}

// enforceDeadline force-cancels at the deadline; the drain may be blocked on the broker.
func (l *lifecycle) enforceDeadline(deadline time.Time) {
	timer := time.NewTimer(max(time.Until(deadline), 0))
	defer timer.Stop()
	select {
	case <-timer.C:
		// One snapshot serves both the log line and await's verdict.
		l.mu.Lock()
		l.deadlineFired = true
		l.deadlineSnap = l.countsLocked()
		snap := l.deadlineSnap
		l.mu.Unlock()

		l.force(ErrShuttingDown)
		// Named fields match the Java SDK (docs/semantics.md §11 item 4); slog would render counts as {}.
		l.log.Warn("shutdown deadline reached",
			"active_deliveries", snap.deliveries,
			"running_handlers", snap.handlers,
			"acquiring", snap.acquiring,
			"confirming", snap.confirming)
	case <-l.forceCtx.Done():
	}
}

// abandonedAtDeadline reports what was in flight at the deadline, and whether it fired.
func (l *lifecycle) abandonedAtDeadline() (counts, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deadlineSnap, l.deadlineFired
}

// await blocks until drained or the deadline; ErrAbandoned if work was still in flight.
func (l *lifecycle) await() error {
	l.beginDrain("run returned")
	// No new delivery can begin: the stream reader has stopped.
	l.finishIntake()
	select {
	case <-l.drained:
	case <-l.forceCtx.Done():
	}
	// drained can win after the deadline, so only the snapshot tells clean from abandoned.
	snap, fired := l.abandonedAtDeadline()
	if !fired || snap.deliveries == 0 {
		return nil
	}
	return &abandonedError{
		deliveries: snap.deliveries,
		handlers:   snap.handlers,
		acquiring:  snap.acquiring,
		confirming: snap.confirming,
	}
}

func (l *lifecycle) finishIntake() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.intakeFinished {
		return
	}
	l.intakeFinished = true
	if l.active == 0 {
		l.closeDrainedLocked()
	}
}

// stop releases the lifecycle and cancels the force context.
func (l *lifecycle) stop() {
	l.stopOnce.Do(func() {
		close(l.stopped)
		l.force(ErrShuttingDown)
	})
}

func (l *lifecycle) isDraining() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.draining
}

// shutdownDeadline reports the shared deadline, if drain has begun.
func (l *lifecycle) shutdownDeadline() (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deadline, l.draining
}

func (l *lifecycle) counts() counts {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.countsLocked()
}

func (l *lifecycle) countsLocked() counts {
	return counts{
		deliveries: l.active,
		acquiring:  l.acquiring,
		handlers:   l.handlers,
		confirming: l.confirming,
	}
}

func (l *lifecycle) closeDrainedLocked() {
	if !l.drainedClosed {
		l.drainedClosed = true
		close(l.drained)
	}
}

// phase is what a delivery's capacity token is spent on, from receipt to confirmation.
type phase int

const (
	phaseNone phase = iota
	phaseAcquiring
	phaseRunning
	phaseConfirming
)

// work is one delivery's claim, so each exit decrements exactly what it incremented.
type work struct {
	lc  *lifecycle
	mu  sync.Mutex
	cur phase
}

// begin registers a new active delivery, in its acquisition phase.
func (l *lifecycle) begin() *work {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active++
	l.acquiring++
	return &work{lc: l, cur: phaseAcquiring}
}

// acceptHandler is the linearization point against shutdown, decided under beginDrain's lock.
func (w *work) acceptHandler() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cur != phaseAcquiring {
		return false
	}
	w.lc.mu.Lock()
	defer w.lc.mu.Unlock()
	if w.lc.draining {
		return false
	}
	w.lc.acquiring--
	w.lc.handlers++
	w.cur = phaseRunning
	return true
}

// confirming moves this delivery into its confirmation phase.
func (w *work) confirming() {
	w.to(phaseConfirming)
}

func (w *work) to(next phase) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cur == phaseNone || w.cur == next {
		return
	}
	w.lc.mu.Lock()
	defer w.lc.mu.Unlock()
	w.lc.countOf(w.cur, -1)
	w.lc.countOf(next, +1)
	w.cur = next
}

// end finishes the delivery. Idempotent.
func (w *work) end() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cur == phaseNone {
		return
	}
	w.lc.mu.Lock()
	defer w.lc.mu.Unlock()
	w.lc.countOf(w.cur, -1)
	w.cur = phaseNone
	w.lc.active--
	if w.lc.draining && w.lc.intakeFinished && w.lc.active == 0 {
		w.lc.closeDrainedLocked()
	}
}

// countOf adjusts the counter for one phase. Callers hold l.mu.
func (l *lifecycle) countOf(p phase, delta int) {
	switch p {
	case phaseAcquiring:
		l.acquiring += delta
	case phaseRunning:
		l.handlers += delta
	case phaseConfirming:
		l.confirming += delta
	}
}
