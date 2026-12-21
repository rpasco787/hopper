package io.github.rpasco787.hopper.worker;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Status;
import java.nio.channels.ClosedChannelException;
import org.junit.jupiter.api.Test;

/**
 * grpc-netty reports a write onto a just-killed connection as UNKNOWN "channel closed" with a
 * ClosedChannelException cause, where Go reports UNAVAILABLE. It is the network, so it must be
 * retried and never end a lease; otherwise a killed broker loses an Ack and the job reruns.
 */
class NetworkStatusTest {
    private static Status channelClosed() {
        return Status.UNKNOWN.withDescription("channel closed").withCause(new ClosedChannelException());
    }

    @Test
    void aClosedChannelIsTheNetwork() {
        assertTrue(Heartbeat.isNetwork(channelClosed()));
        assertTrue(Heartbeat.isNetwork(Status.UNAVAILABLE));
        assertTrue(Heartbeat.isNetwork(Status.DEADLINE_EXCEEDED));
    }

    @Test
    void anUnknownWithoutThatCauseIsNot() {
        assertFalse(Heartbeat.isNetwork(Status.UNKNOWN));
        assertFalse(Heartbeat.isNetwork(Status.UNKNOWN.withDescription("channel closed")));
        assertFalse(Heartbeat.isNetwork(Status.UNKNOWN.withCause(new IllegalStateException("x"))));
        assertFalse(Heartbeat.isNetwork(Status.INTERNAL.withCause(new ClosedChannelException())));
    }

    @Test
    void aRenewalThatMeetsAClosedChannelRetriesInsteadOfLosingTheLease() {
        assertNull(Heartbeat.classify(channelClosed()));
        assertNotNull(Heartbeat.classify(Status.UNKNOWN));
    }
}
