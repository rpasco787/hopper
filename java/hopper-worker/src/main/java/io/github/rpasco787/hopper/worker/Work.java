package io.github.rpasco787.hopper.worker;

import java.util.concurrent.locks.ReentrantLock;

/**
 * One delivery's claim on the lifecycle, so a delivery that ends early still decrements exactly
 * the counters it incremented, exactly once.
 */
final class Work {
    enum Phase { NONE, ACQUIRING, RUNNING, CONFIRMING }

    private final Lifecycle lc;
    private final ReentrantLock lock = new ReentrantLock();
    private Phase cur = Phase.ACQUIRING;

    Work(Lifecycle lc) {
        this.lc = lc;
    }

    /**
     * The linearization point with shutdown, under the lock beginDrain takes: true means the
     * handler runs and the drain waits for it; false means the job is nacked unstarted.
     */
    boolean acceptHandler() {
        lock.lock();
        try {
            if (cur != Phase.ACQUIRING || !lc.accept()) {
                return false;
            }
            cur = Phase.RUNNING;
            return true;
        } finally {
            lock.unlock();
        }
    }

    void confirming() {
        lock.lock();
        try {
            if (cur == Phase.NONE || cur == Phase.CONFIRMING) {
                return;
            }
            lc.move(cur, Phase.CONFIRMING);
            cur = Phase.CONFIRMING;
        } finally {
            lock.unlock();
        }
    }

    /** Finishes the delivery. Idempotent: it is finished once, however many paths lead here. */
    void end() {
        lock.lock();
        try {
            if (cur == Phase.NONE) {
                return;
            }
            lc.finish(cur);
            cur = Phase.NONE;
        } finally {
            lock.unlock();
        }
    }
}
