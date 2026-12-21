package io.github.rpasco787.hopper.worker;

/**
 * Ends a stream that sent more jobs than it had credit for (worker/stream.go errOverDelivery).
 * The excess job is not started: running it would need a token that doesn't exist.
 */
final class OverDeliveryException extends Exception {
    private static final long serialVersionUID = 1L;

    static final String TEXT = "worker: the broker exceeded the credit it was given";

    OverDeliveryException(String detail) {
        super(TEXT + ": " + detail);
    }
}
