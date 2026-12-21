package io.github.rpasco787.hopper.worker;

import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The SDK's side of a {@link JobContext}. The thread is interrupted only while the handler runs;
 * {@link #finished()} clears any stale interrupt, which would cancel the confirmation's call.
 */
final class HandlerContext implements JobContext {
    private final Job job;
    private final ReentrantLock lock = new ReentrantLock();
    private StopReason reason;
    private Thread thread;
    private boolean running;

    HandlerContext(Job job) {
        this.job = job;
    }

    /** Marks the handler running on thread, the caller; interrupts it at once if already stopped. */
    void bind(Thread thread) {
        lock.lock();
        try {
            this.thread = thread;
            this.running = true;
            if (reason != null) {
                thread.interrupt();
            }
        } finally {
            lock.unlock();
        }
    }

    /** First reason wins; interrupts a running handler. Returns whether this call set the reason. */
    boolean stop(StopReason why) {
        lock.lock();
        try {
            if (reason != null) {
                return false;
            }
            reason = why;
            if (running) {
                thread.interrupt();
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Called by the bound thread when the handler returns: no interrupt reaches it after this. */
    void finished() {
        lock.lock();
        try {
            if (Thread.currentThread() != thread) {
                throw new IllegalStateException("finished() called from " + Thread.currentThread()
                        + ", not the handler's thread " + thread);
            }
            running = false;
            Thread.interrupted(); // clear a stale flag: the thread confirms next
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Job job() {
        return job;
    }

    @Override
    public boolean isStopped() {
        lock.lock();
        try {
            return reason != null;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<StopReason> stopReason() {
        lock.lock();
        try {
            return Optional.ofNullable(reason);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void throwIfStopped() throws JobStoppedException {
        Optional<StopReason> r = stopReason();
        if (r.isPresent()) {
            throw new JobStoppedException(r.get());
        }
    }
}
