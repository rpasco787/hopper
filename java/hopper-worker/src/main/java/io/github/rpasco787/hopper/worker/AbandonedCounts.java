package io.github.rpasco787.hopper.worker;

/**
 * What was still in flight when the shutdown deadline fired. None of these jobs is lost: their
 * leases expire and the broker redelivers them under the normal retry policy.
 *
 * @param deliveries every active delivery; the other three add up to it
 * @param handlers handlers still running
 * @param acquiring deliveries still proving ownership before their handler
 * @param confirming deliveries still acking or nacking
 */
public record AbandonedCounts(int deliveries, int handlers, int acquiring, int confirming) {}
