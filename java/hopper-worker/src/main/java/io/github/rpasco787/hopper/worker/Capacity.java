package io.github.rpasco787.hopper.worker;

import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/**
 * The worker's fixed pool of concurrency tokens (worker/stream.go capacity). At any moment
 * every token is in exactly one place:
 *
 * <pre>free tokens + credit outstanding on the stream + active deliveries = concurrency</pre>
 *
 * A delivery holds its token through the confirmation, even if its handler ignores its stop;
 * otherwise the worker would run more jobs than its concurrency.
 */
final class Capacity {
    private final int size;
    private final EventLog log;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private int free;

    Capacity(int size, EventLog log) {
        this.size = size;
        this.log = log;
        this.free = size;
    }

    /** Claims every free token without blocking. */
    int takeAll() {
        lock.lock();
        try {
            int n = free;
            free = 0;
            return n;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Blocks until a token is free or stop is true, re-checking stop on each {@link #wake()}.
     * Returns every free token (at least one), or 0 if stopped; a stop already set wins over a
     * free token, which stays in the pool.
     */
    int takeOneOrWake(BooleanSupplier stop) throws InterruptedException {
        lock.lock();
        try {
            while (true) {
                if (stop.getAsBoolean()) {
                    return 0;
                }
                if (free > 0) {
                    int n = free;
                    free = 0;
                    return n;
                }
                changed.await();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns one token. An over-release is an SDK bug: it is logged and dropped rather than
     * raising the configured concurrency.
     */
    void release() {
        boolean over;
        lock.lock();
        try {
            over = free >= size;
            if (!over) {
                free++;
                changed.signalAll();
            }
        } finally {
            lock.unlock();
        }
        if (over) {
            log.log(EventLog.Level.ERROR, LogMessages.CAPACITY_OVER_RELEASED, "concurrency", size);
        }
    }

    /** Wakes every waiter to re-check its stop condition. */
    void wake() {
        lock.lock();
        try {
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Free tokens now; for tests. */
    int free() {
        lock.lock();
        try {
            return free;
        } finally {
            lock.unlock();
        }
    }
}
