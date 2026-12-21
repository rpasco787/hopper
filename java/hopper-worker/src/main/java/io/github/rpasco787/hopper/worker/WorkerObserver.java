package io.github.rpasco787.hopper.worker;

import java.time.Duration;

/**
 * Receives handler lifecycle events, for metrics. Called synchronously on delivery threads, so
 * implementations must be thread-safe, fast and must not throw (the SDK doesn't catch them).
 */
public interface WorkerObserver {
    /** Called once the handler has been accepted to run; never for a job nacked unstarted. */
    void handlerStarted(String queue);

    /** Called when the handler returns, with how it returned and its time from start to return. */
    void handlerFinished(String queue, HandlerStatus status, Duration elapsed);
}
