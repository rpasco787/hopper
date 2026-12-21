package io.github.rpasco787.hopper.client;

import io.grpc.Status;

/**
 * A call to the broker failed; the original {@code StatusRuntimeException} is the cause.
 *
 * <p>The client never retries. If {@link #outcomeUnknown()} is true the write may have
 * committed: retry an {@code enqueue} only with an idempotency key, and never resend an
 * unkeyed batch. Codes without a subclass, INTERNAL included, are a plain {@code HopperException}.
 */
public class HopperException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final Status.Code code;
    private final boolean outcomeUnknown;

    HopperException(String message, Status.Code code, boolean outcomeUnknown, Throwable cause) {
        super(message, cause);
        this.code = code;
        this.outcomeUnknown = outcomeUnknown;
    }

    /** The gRPC status code the broker (or the transport) answered with. */
    public Status.Code code() {
        return code;
    }

    /** Whether the call may have taken effect although it failed. Always false for reads. */
    public boolean outcomeUnknown() {
        return outcomeUnknown;
    }
}
