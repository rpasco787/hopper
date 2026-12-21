package io.github.rpasco787.hopper.worker;

import io.grpc.Channel;

/**
 * Owns a delivery from dispatch to completion on its own thread; tests substitute a stub.
 */
@FunctionalInterface
interface DeliveryRunner {
    void run(Lifecycle lc, Work work, Channel channel, Delivery d);
}
