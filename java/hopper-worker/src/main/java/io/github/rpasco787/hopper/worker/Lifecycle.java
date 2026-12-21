package io.github.rpasco787.hopper.worker;

import io.grpc.Context;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Owns shutdown and the in-flight counts, under one lock. There is exactly one deadline, set by
 * the first drain and shared by every shutdown step: separate budgets would add up past the
 * configured timeout.
 */
final class Lifecycle {
    record Counts(int deliveries, int acquiring, int handlers, int confirming) {}

    private final Duration timeout;
    private final TimeSource time;
    private final EventLog log;

    private final Context.CancellableContext force = Context.ROOT.withCancellation();

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final List<Runnable> drainListeners = new ArrayList<>();
    private final Set<HandlerContext> handlerContexts = new LinkedHashSet<>();
    private boolean draining;
    private long deadline;
    private int active;
    private int acquiring;
    private int handlers;
    private int confirming;
    private boolean intakeFinished;
    private boolean drained;
    private boolean stopped;
    private TimeSource.Timer deadlineTimer;
    // What was in flight when the deadline fired. The verdict must use this snapshot: abandoned
    // deliveries decrement the counters on the way out, so a later look can seem clean.
    private boolean deadlineFired;
    private Counts deadlineSnap;

    Lifecycle(Duration timeout, TimeSource time, EventLog log) {
        this.timeout = timeout;
        this.time = time;
        this.log = log;
    }

    /** The root of every RPC the worker makes. Cancelled at the deadline and when run() ends. */
    Context.CancellableContext forceContext() {
        return force;
    }

    /** Starts the drain; safe from anywhere. Only the first call counts, so none extends the deadline. */
    void beginDrain(String reason) {
        Counts snap;
        long dl;
        List<Runnable> listeners;
        lock.lock();
        try {
            if (draining) {
                return;
            }
            draining = true;
            dl = time.nanoTime() + timeout.toNanos();
            deadline = dl;
            snap = countsLocked();
            listeners = List.copyOf(drainListeners);
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        Instant wallDeadline = Instant.now().plus(timeout);
        // Signal and arm the timer before logging, so a slow log line delays neither.
        listeners.forEach(Runnable::run);
        TimeSource.Timer t = time.schedule(this::enforceDeadline, dl - time.nanoTime());
        lock.lock();
        try {
            if (stopped) {
                t.cancel();
            } else {
                deadlineTimer = t;
            }
        } finally {
            lock.unlock();
        }
        // test/accounting relies on these counts, so they are the snapshot taken under the lock.
        log.log(EventLog.Level.INFO, LogMessages.SHUTDOWN_STARTED,
                "reason", reason,
                "deadline", DateTimeFormatter.ISO_INSTANT.format(wallDeadline),
                "timeout", GoDuration.format(timeout),
                "active_deliveries", snap.deliveries(),
                "running_handlers", snap.handlers());
    }

    /** Cancels the transport outright: the drain itself may be stuck on an unanswered half-close. */
    private void enforceDeadline() {
        Counts snap;
        List<HandlerContext> running;
        lock.lock();
        try {
            if (stopped || deadlineFired) {
                return;
            }
            deadlineSnap = countsLocked();
            deadlineFired = true;
            snap = deadlineSnap;
            running = List.copyOf(handlerContexts);
        } finally {
            lock.unlock();
        }
        for (HandlerContext c : running) {
            c.stop(StopReason.SHUTTING_DOWN);
        }
        cancelForce();
        log.log(EventLog.Level.WARN, LogMessages.SHUTDOWN_DEADLINE_REACHED,
                "active_deliveries", snap.deliveries(),
                "running_handlers", snap.handlers(),
                "acquiring", snap.acquiring(),
                "confirming", snap.confirming());
    }

    private void cancelForce() {
        force.cancel(new IllegalStateException(StopReason.SHUTTING_DOWN.text()));
        lock.lock();
        try {
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Runs listener once when the drain begins; at once if it already has. */
    void onDrain(Runnable listener) {
        boolean now;
        lock.lock();
        try {
            now = draining;
            if (!now) {
                drainListeners.add(listener);
            }
        } finally {
            lock.unlock();
        }
        if (now) {
            listener.run();
        }
    }

    /** The deadline stops a registered handler with SHUTTING_DOWN; one registered after it, at once. */
    void register(HandlerContext ctx) {
        boolean late;
        lock.lock();
        try {
            late = deadlineFired || stopped;
            if (!late) {
                handlerContexts.add(ctx);
            }
        } finally {
            lock.unlock();
        }
        if (late) {
            ctx.stop(StopReason.SHUTTING_DOWN);
        }
    }

    void unregister(HandlerContext ctx) {
        lock.lock();
        try {
            handlerContexts.remove(ctx);
        } finally {
            lock.unlock();
        }
    }

    boolean isDraining() {
        lock.lock();
        try {
            return draining;
        } finally {
            lock.unlock();
        }
    }

    /** The root context was cancelled: by the deadline, or because run() ended. */
    boolean forced() {
        return force.isCancelled();
    }

    /** The shared deadline, on the TimeSource, once the drain has begun. */
    OptionalLong shutdownDeadline() {
        lock.lock();
        try {
            return draining ? OptionalLong.of(deadline) : OptionalLong.empty();
        } finally {
            lock.unlock();
        }
    }

    /** For tests. */
    boolean isDrained() {
        lock.lock();
        try {
            return drained;
        } finally {
            lock.unlock();
        }
    }

    Counts counts() {
        lock.lock();
        try {
            return countsLocked();
        } finally {
            lock.unlock();
        }
    }

    private Counts countsLocked() {
        return new Counts(active, acquiring, handlers, confirming);
    }

    Work begin() {
        lock.lock();
        try {
            active++;
            acquiring++;
        } finally {
            lock.unlock();
        }
        return new Work(this);
    }

    /** No delivery begins after this; call only once the reader has stopped (buffered deliveries). */
    void finishIntake() {
        lock.lock();
        try {
            if (intakeFinished) {
                return;
            }
            intakeFinished = true;
            if (active == 0) {
                drained = true;
                changed.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drains and blocks until drained or forced; returns what the deadline abandoned (judged by
     * deadlineSnap, since "drained" can follow an abandonment). Interrupts are deferred.
     */
    Optional<AbandonedCounts> await() {
        beginDrain("run returned");
        finishIntake();
        boolean interrupted = false;
        lock.lock();
        try {
            while (!drained && !force.isCancelled()) {
                try {
                    changed.await();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (!deadlineFired || deadlineSnap.deliveries() == 0) {
                return Optional.empty();
            }
            Counts s = deadlineSnap;
            return Optional.of(new AbandonedCounts(s.deliveries(), s.handlers(), s.acquiring(), s.confirming()));
        } finally {
            lock.unlock();
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Cancels the root context, so no SDK thread outlives run(). */
    void stop() {
        TimeSource.Timer t;
        lock.lock();
        try {
            if (stopped) {
                return;
            }
            stopped = true;
            t = deadlineTimer;
        } finally {
            lock.unlock();
        }
        if (t != null) {
            t.cancel();
        }
        cancelForce();
    }

    /** Work.acceptHandler's half: refused once draining. */
    boolean accept() {
        lock.lock();
        try {
            if (draining) {
                return false;
            }
            acquiring--;
            handlers++;
            return true;
        } finally {
            lock.unlock();
        }
    }

    void move(Work.Phase from, Work.Phase to) {
        lock.lock();
        try {
            count(from, -1);
            count(to, +1);
        } finally {
            lock.unlock();
        }
    }

    void finish(Work.Phase from) {
        lock.lock();
        try {
            count(from, -1);
            active--;
            if (draining && intakeFinished && active == 0) {
                drained = true;
                changed.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    private void count(Work.Phase p, int delta) {
        switch (p) {
            case ACQUIRING -> acquiring += delta;
            case RUNNING -> handlers += delta;
            case CONFIRMING -> confirming += delta;
            case NONE -> { }
        }
    }
}
