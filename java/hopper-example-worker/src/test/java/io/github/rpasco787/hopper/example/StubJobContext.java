package io.github.rpasco787.hopper.example;

import io.github.rpasco787.hopper.worker.Job;
import io.github.rpasco787.hopper.worker.JobContext;
import io.github.rpasco787.hopper.worker.StopReason;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A JobContext a test can stop the way the SDK does: reason first, then interrupt.
 *
 * <p>It carries no {@link Job} and can't throw JobStoppedException: both constructors are
 * private to the SDK's sealed package.
 */
final class StubJobContext implements JobContext {
    private final AtomicReference<StopReason> reason = new AtomicReference<>();

    /** Sets the reason, then interrupts {@code handler}, in the SDK's order. */
    void stop(StopReason why, Thread handler) {
        reason.set(why);
        handler.interrupt();
    }

    @Override
    public Job job() {
        throw new UnsupportedOperationException("the stub carries no Job; Handlers takes a Work");
    }

    @Override
    public boolean isStopped() {
        return reason.get() != null;
    }

    @Override
    public Optional<StopReason> stopReason() {
        return Optional.ofNullable(reason.get());
    }

    @Override
    public void throwIfStopped() {
        StopReason why = reason.get();
        if (why != null) {
            throw new IllegalStateException("stopped: " + why);
        }
    }
}
