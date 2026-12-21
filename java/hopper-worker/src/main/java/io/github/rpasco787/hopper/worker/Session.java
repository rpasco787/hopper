package io.github.rpasco787.hopper.worker;

import io.github.rpasco787.hopper.proto.v1.HopperServiceGrpc;
import io.github.rpasco787.hopper.proto.v1.LeaseJobsRequest;
import io.github.rpasco787.hopper.proto.v1.LeaseJobsResponse;
import io.github.rpasco787.hopper.proto.v1.Subscription;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One lease stream and its credit ledger. Deliveries from an old stream keep running and keep
 * their tokens after a reconnect.
 *
 * <p>Threads: run()'s caller opens the call and subscribes; the non-blocking Reader dispatches
 * each delivery to a virtual thread; one writer thread does every later send. Sends run inside
 * streamCtx, so a forced shutdown unblocks them.
 */
final class Session {
    record Config(List<String> queues, String workerId, Duration leaseDuration,
                  Map<String, JobHandler> handlers, DeliveryRunner runner) {}

    private static final AtomicLong DELIVERY_NUMBER = new AtomicLong();

    private final Config config;
    private final Lifecycle lc;
    private final Channel channel;
    private final Capacity capacity;
    private final TimeSource time;
    private final EventLog log;
    private final Runnable onInterrupt;
    private final CreditLedger ledger;

    private final Context.CancellableContext streamCtx;
    private final CountDownLatch readDone = new CountDownLatch(1);
    private final Object causeLock = new Object();
    private Status cause;
    private boolean causeSet;
    private volatile ClientCallStreamObserver<LeaseJobsRequest> request;

    /** onInterrupt runs when the calling thread is interrupted while it waits; the wait goes on. */
    Session(Config config, Lifecycle lc, Channel channel, Capacity capacity, TimeSource time, EventLog log,
            Runnable onInterrupt) {
        this(config, lc, channel, capacity, time, log, onInterrupt, new CreditLedger());
    }

    /** The worker always passes a new ledger: the start rule requires one per stream. */
    Session(Config config, Lifecycle lc, Channel channel, Capacity capacity, TimeSource time, EventLog log,
            Runnable onInterrupt, CreditLedger ledger) {
        this.config = config;
        this.lc = lc;
        this.channel = channel;
        this.capacity = capacity;
        this.time = time;
        this.log = log;
        this.onInterrupt = onInterrupt;
        this.ledger = ledger;
        // Created up front so a forced shutdown can cancel stream establishment too.
        this.streamCtx = lc.forceContext().withCancellation();
    }

    int deliveryCount() {
        return ledger.deliveredCount();
    }

    /** Holds one stream until it ends; returns its failure status, or null for a clean or forced end. */
    Status run() {
        Thread writer = null;
        try {
            writer = streamCtx.call(() -> {
                open();
                subscribe();
                return Thread.ofVirtual().name("hopper-writer").start(streamCtx.wrap(this::write));
            });
        } catch (Exception e) {
            end(Status.fromThrowable(e));
        }
        // No timeout of its own: the shared shutdown deadline cancels streamCtx.
        awaitUninterruptibly(readDone);
        streamCtx.cancel(null);
        capacity.wake();
        if (writer != null) {
            joinUninterruptibly(writer);
        }
        ledger.reconcile(capacity);
        log.log(EventLog.Level.INFO, LogMessages.STREAM_CLOSED, "delivered", ledger.deliveredCount());

        if (lc.forced()) {
            return null;
        }
        synchronized (causeLock) {
            return cause;
        }
    }

    private void open() {
        HopperServiceGrpc.newStub(channel).leaseJobs(new Reader());
    }

    /** Advertises only free capacity: handlers from a previous stream still hold theirs. */
    private void subscribe() {
        int initial = capacity.takeAll();
        Subscription.Builder sub = Subscription.newBuilder()
                .addAllQueues(config.queues())
                .setWorkerId(config.workerId())
                .setCredit(initial);
        if (config.leaseDuration().isPositive()) {
            Duration d = config.leaseDuration();
            sub.setLeaseDuration(com.google.protobuf.Duration.newBuilder()
                    .setSeconds(d.getSeconds()).setNanos(d.getNano()).build());
        }
        LeaseJobsRequest msg = LeaseJobsRequest.newBuilder().setSubscribe(sub).build();
        ClientCallStreamObserver<LeaseJobsRequest> out = request;
        try {
            ledger.reserveAndSend(initial, time, () -> out.onNext(msg));
        } catch (IllegalStateException cancelled) {
            return; // the call already ended; its status is on its way to the reader
        }
        log.log(EventLog.Level.INFO, LogMessages.STREAM_OPENED, "queues", config.queues(), "credit", initial);
    }

    private boolean ended() {
        return readDone.getCount() == 0 || streamCtx.isCancelled();
    }

    /**
     * Every send after the subscription. Drain is rechecked once tokens are held, so a token
     * freed as the drain begins buys no work.
     */
    private void write() {
        ClientCallStreamObserver<LeaseJobsRequest> out = request;
        try {
            while (true) {
                int taken = capacity.takeOneOrWake(() -> lc.isDraining() || ended());
                if (lc.isDraining()) {
                    ledger.reserveUnsent(taken); // never sent: carries no instant
                    out.onCompleted();
                    return;
                }
                if (ended()) {
                    ledger.reserveUnsent(taken); // reconcile returns them
                    return;
                }
                // Reserve before sending, so a fast delivery finds it; a failed send is reconciled.
                LeaseJobsRequest credit = LeaseJobsRequest.newBuilder().setCredit(taken).build();
                ledger.reserveAndSend(taken, time, () -> out.onNext(credit));
            }
        } catch (IllegalStateException cancelled) {
            // The call was cancelled: the stream has ended.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** First cause wins. */
    private void end(Status why) {
        synchronized (causeLock) {
            if (!causeSet) {
                causeSet = true;
                cause = why;
            }
        }
        readDone.countDown();
        capacity.wake();
    }

    private boolean over() {
        synchronized (causeLock) {
            return causeSet;
        }
    }

    private final class Reader implements ClientResponseObserver<LeaseJobsRequest, LeaseJobsResponse> {
        @Override
        public void beforeStart(ClientCallStreamObserver<LeaseJobsRequest> requestStream) {
            request = requestStream;
        }

        /** Must never block or call the network. */
        @Override
        public void onNext(LeaseJobsResponse resp) {
            if (over()) {
                return; // a stream being ended carries nothing more worth starting
            }
            io.github.rpasco787.hopper.proto.v1.Job p = resp.getJob();
            var match = ledger.spend();
            if (match.isEmpty()) {
                var e = new OverDeliveryException("job \"" + p.getId() + "\" arrived with no credit outstanding");
                Status s = Status.CANCELLED.withDescription(e.getMessage()).withCause(e);
                synchronized (causeLock) {
                    if (!causeSet) {
                        causeSet = true;
                        cause = s;
                    }
                }
                request.cancel(e.getMessage(), e);
                return;
            }
            long received = time.nanoTime();
            Delivery d;
            try {
                d = Delivery.parse(p, received);
            } catch (MalformedDeliveryException e) {
                // Nothing in it can be trusted, so there's no id/lease pair worth nacking.
                log.log(EventLog.Level.ERROR, LogMessages.MALFORMED_DELIVERY, "err", e.getMessage(),
                        "job_id", p.getId(), "lease_id", p.getLeaseId());
                capacity.release();
                return;
            }
            d.matched(match.get());
            d.handler(config.handlers().get(d.job().queue()));
            dispatch(d);
        }

        @Override
        public void onError(Throwable t) {
            end(Status.fromThrowable(t));
        }

        @Override
        public void onCompleted() {
            end(null);
        }
    }

    /**
     * Runs a delivery on its own virtual thread so a slow broker can't stall the reader. The
     * token is released before wk.end(), so a drained worker is never still short a slot.
     */
    private void dispatch(Delivery d) {
        Work wk = lc.begin();
        Thread.ofVirtual().name("hopper-delivery-" + DELIVERY_NUMBER.incrementAndGet()).start(() -> {
            try {
                config.runner().run(lc, wk, channel, d);
            } finally {
                try {
                    capacity.release();
                } finally {
                    wk.end();
                }
            }
        });
    }

    private void awaitUninterruptibly(CountDownLatch latch) {
        while (true) {
            try {
                latch.await();
                return;
            } catch (InterruptedException e) {
                onInterrupt.run();
            }
        }
    }

    private void joinUninterruptibly(Thread t) {
        while (true) {
            try {
                t.join();
                return;
            } catch (InterruptedException e) {
                onInterrupt.run();
            }
        }
    }
}
