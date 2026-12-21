package io.github.rpasco787.hopper.worker;

import java.util.Optional;

/**
 * A handler's job and stop state. The SDK sets the stop reason before interrupting the thread.
 * A handler that ignores both keeps its concurrency slot until it returns, and its job may be
 * redelivered elsewhere meanwhile.
 */
public interface JobContext {
    Job job();

    boolean isStopped();

    Optional<StopReason> stopReason();

    /** @throws JobStoppedException if the SDK has stopped this handler */
    void throwIfStopped() throws JobStoppedException;
}
