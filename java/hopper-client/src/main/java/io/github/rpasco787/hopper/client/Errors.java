package io.github.rpasco787.hopper.client;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Maps a gRPC status to a typed exception, including whether a failed write may
 * still have happened (table in docs/design/java-producer-client.md).
 */
final class Errors {
    private Errors() {}

    /** {@code mutating} is false for reads, whose outcome is never unknown. */
    static HopperException wrap(String op, StatusRuntimeException e, boolean mutating) {
        Status status = e.getStatus();
        Status.Code code = status.getCode();
        String description = status.getDescription();
        String message = "hopper: " + op + ": " + code + (description == null ? "" : ": " + description);

        // An interrupted blocking call is cancelled with InterruptedException as
        // its cause; restore the flag so the caller still sees the interrupt.
        if (e.getCause() instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }

        return switch (code) {
            // Broker validation writes nothing (docs/semantics.md §8).
            case INVALID_ARGUMENT -> new InvalidRequestException(message, code, false, e);
            case NOT_FOUND -> new JobNotFoundException(message, code, false, e);
            case FAILED_PRECONDITION -> new JobTerminalException(message, code, false, e);
            // A response over 4 MiB can follow committed writes (§8).
            case RESOURCE_EXHAUSTED -> new ResourceExhaustedException(message, code, mutating, e);
            // The call may have taken effect (§5).
            case UNAVAILABLE -> new BrokerUnavailableException(message, code, mutating, e);
            case DEADLINE_EXCEEDED -> new DeadlineExceededException(message, code, mutating, e);
            // Refused before the broker looked at the request.
            case UNIMPLEMENTED, UNAUTHENTICATED, PERMISSION_DENIED -> new HopperException(message, code, false, e);
            // INTERNAL, CANCELLED, UNKNOWN and the rest: nothing says it did not happen.
            default -> new HopperException(message, code, mutating, e);
        };
    }
}
