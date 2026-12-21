package io.github.rpasco787.hopper.worker;

import java.util.OptionalLong;

/** The start rule; see docs/design/credit-anchored-freshness.md. */
final class StartRule {
    /** Scheduling slack subtracted from every grant: not a proof against a pause. */
    static final long LEASE_SAFETY_MARGIN_NANOS = 500_000_000L;
    /** A delivery read less than grant/FRESH_FRACTION after its credit was sent starts without the check. */
    static final long FRESH_FRACTION = 10;

    private StartRule() {}

    /** min(0.5 s, G/10): a short grant doesn't lose a quarter of itself to slack meant for a long one. */
    static long safetyMargin(long grantNanos) {
        return Math.min(LEASE_SAFETY_MARGIN_NANOS, grantNanos / 10);
    }

    /** The local deadline of a lease granted G, measured from the instant its evidence was sent. */
    static long deadlineFrom(long sentNanos, long grantNanos) {
        return sentNanos + (grantNanos - safetyMargin(grantNanos));
    }

    /**
     * Empty means: take the check. The broker leased the row only after receiving the matched
     * credit, so deadlineFrom(creditSentAt, G) is safe at any age; the age only decides whether
     * enough is left to be worth skipping the check.
     */
    static OptionalLong freshDeadline(boolean creditSent, long creditSentAtNanos,
                                      long receivedNanos, long grantNanos) {
        if (!creditSent || grantNanos <= 0) {
            return OptionalLong.empty();
        }
        long age = receivedNanos - creditSentAtNanos;
        if (age < 0 || age >= grantNanos / FRESH_FRACTION) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(deadlineFrom(creditSentAtNanos, grantNanos));
    }
}
