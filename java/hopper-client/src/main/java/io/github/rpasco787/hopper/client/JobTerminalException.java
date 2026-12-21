package io.github.rpasco787.hopper.client;

import io.grpc.Status;

/** The job is already terminal (FAILED_PRECONDITION), e.g. cancelling a completed or dead job. */
public final class JobTerminalException extends HopperException {
    private static final long serialVersionUID = 1L;

    JobTerminalException(String message, Status.Code code, boolean outcomeUnknown, Throwable cause) {
        super(message, code, outcomeUnknown, cause);
    }
}
