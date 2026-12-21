package io.github.rpasco787.hopper.worker;

/**
 * Every clock reading and wait in the SDK, so tests can use a manual clock. Instants are
 * {@code nanoTime()} readings, compared only by subtraction.
 */
interface TimeSource {
    long nanoTime();

    /** Runs task once, delayNanos from now (at once if not positive). Tasks must not block. */
    Timer schedule(Runnable task, long delayNanos);

    interface Timer {
        /** Stops the task if it has not started. Harmless twice, or after it ran. */
        void cancel();
    }
}
