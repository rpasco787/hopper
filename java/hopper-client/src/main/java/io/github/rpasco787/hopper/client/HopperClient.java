package io.github.rpasco787.hopper.client;

import io.github.rpasco787.hopper.proto.v1.CancelRequest;
import io.github.rpasco787.hopper.proto.v1.CancelResponse;
import io.github.rpasco787.hopper.proto.v1.EnqueueBatchRequest;
import io.github.rpasco787.hopper.proto.v1.EnqueueBatchResponse;
import io.github.rpasco787.hopper.proto.v1.EnqueueRequest;
import io.github.rpasco787.hopper.proto.v1.EnqueueResponse;
import io.github.rpasco787.hopper.proto.v1.GetJobRequest;
import io.github.rpasco787.hopper.proto.v1.GetJobResponse;
import io.github.rpasco787.hopper.proto.v1.HopperServiceGrpc;
import io.github.rpasco787.hopper.proto.v1.Job;
import io.github.rpasco787.hopper.proto.v1.JobSpec;
import io.github.rpasco787.hopper.proto.ChannelDefaults;
import io.grpc.Channel;
import io.grpc.ChannelCredentials;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Producer-side broker client: enqueue, enqueue a batch, cancel and read a job.
 * Thread-safe. Calls block (use virtual threads), each under a deadline that is
 * also cancelled at the broker.
 *
 * <p>Nothing is retried for you; see {@link HopperException#outcomeUnknown()}.
 * {@link #enqueueBatch} is not atomic: retry a failed batch whole with the same
 * per-item keys.
 */
public final class HopperClient implements AutoCloseable {
    static final Duration DEFAULT_CALL_TIMEOUT = Duration.ofSeconds(30);

    private static final Duration CLOSE_GRACE = Duration.ofSeconds(5);

    private final HopperServiceGrpc.HopperServiceBlockingStub stub;
    private final Duration callTimeout;
    /** Null for a wrapped channel, which the caller owns. */
    private final ManagedChannel owned;

    private HopperClient(Channel channel, Duration callTimeout, ManagedChannel owned) {
        this.stub = HopperServiceGrpc.newBlockingStub(channel);
        this.callTimeout = callTimeout;
        this.owned = owned;
    }

    /**
     * Connects in plaintext with 30 s calls, rotating across every address {@code target}
     * resolves to. Lazy: a down broker fails the first call, not this. {@link #close()} shuts the channel.
     */
    public static HopperClient connect(String target) {
        return builder(target).build();
    }

    /** Options for a client that dials its own channel. */
    public static Builder builder(String target) {
        return new Builder(target);
    }

    public static final class Builder {
        private final String target;
        private ChannelCredentials credentials = InsecureChannelCredentials.create();
        private Duration callTimeout = DEFAULT_CALL_TIMEOUT;

        private Builder(String target) {
            this.target = Objects.requireNonNull(target, "target");
        }

        /** Replaces the plaintext default, e.g. with {@code TlsChannelCredentials.create()}. */
        public Builder credentials(ChannelCredentials credentials) {
            this.credentials = Objects.requireNonNull(credentials, "credentials");
            return this;
        }

        /** Timeout for calls not given their own. Default 30 s. */
        public Builder callTimeout(Duration callTimeout) {
            this.callTimeout = requirePositive(callTimeout);
            return this;
        }

        /** Dials the target with {@link ChannelDefaults}. */
        public HopperClient build() {
            ManagedChannel channel = ChannelDefaults.open(target, credentials, b -> {});
            return new HopperClient(channel, callTimeout, channel);
        }
    }

    /** A client over a caller-owned channel, which {@link #close()} leaves open. 30 s calls. */
    public static HopperClient wrap(Channel channel) {
        return wrap(channel, DEFAULT_CALL_TIMEOUT);
    }

    /** As {@link #wrap(Channel)}, with {@code callTimeout} for calls that are not given their own. */
    public static HopperClient wrap(Channel channel, Duration callTimeout) {
        Objects.requireNonNull(channel, "channel");
        return new HopperClient(channel, requirePositive(callTimeout), null);
    }

    private static Duration requirePositive(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be positive, got " + timeout);
        }
        return timeout;
    }

    private HopperServiceGrpc.HopperServiceBlockingStub within(Duration timeout) {
        return stub.withDeadlineAfter(requirePositive(timeout).toNanos(), TimeUnit.NANOSECONDS);
    }

    /** Adds one job. Retrying after a failure is safe only with an idempotency key. */
    public JobResult enqueue(NewJob job) {
        return enqueue(job, callTimeout);
    }

    public JobResult enqueue(NewJob job, Duration timeout) {
        Objects.requireNonNull(job, "job");
        EnqueueResponse response;
        try {
            response = within(timeout).enqueue(EnqueueRequest.newBuilder().setJob(job.toSpec()).build());
        } catch (StatusRuntimeException e) {
            throw Errors.wrap("enqueue", e, true);
        }
        return toResult(response.getJob(), response.getDeduplicated());
    }

    /**
     * Adds jobs in one call, not atomically: a failure can leave committed jobs.
     * Results are in request order. A null entry throws before anything is sent.
     */
    public List<JobResult> enqueueBatch(List<NewJob> jobs) {
        return enqueueBatch(jobs, callTimeout);
    }

    public List<JobResult> enqueueBatch(List<NewJob> jobs, Duration timeout) {
        Objects.requireNonNull(jobs, "jobs");
        List<JobSpec> specs = new ArrayList<>(jobs.size());
        for (int i = 0; i < jobs.size(); i++) {
            specs.add(Objects.requireNonNull(jobs.get(i), "jobs[" + i + "] is null").toSpec());
        }
        EnqueueBatchResponse response;
        try {
            response = within(timeout).enqueueBatch(EnqueueBatchRequest.newBuilder().addAllJobs(specs).build());
        } catch (StatusRuntimeException e) {
            throw Errors.wrap("enqueue batch", e, true);
        }
        List<JobResult> results = new ArrayList<>(response.getResultsCount());
        for (EnqueueResponse result : response.getResultsList()) {
            results.add(toResult(result.getJob(), result.getDeduplicated()));
        }
        return List.copyOf(results);
    }

    /** Cancels a job, idempotently. A completed or dead job throws {@link JobTerminalException}. */
    public CancelResult cancel(UUID id) {
        return cancel(id, callTimeout);
    }

    public CancelResult cancel(UUID id, Duration timeout) {
        Objects.requireNonNull(id, "id");
        CancelResponse response;
        try {
            response = within(timeout).cancel(CancelRequest.newBuilder().setId(id.toString()).build());
        } catch (StatusRuntimeException e) {
            throw Errors.wrap("cancel", e, true);
        }
        JobResult job = toResult(response.getJob(), false);
        return new CancelResult(job.id(), job.state(), response.getAlreadyCancelled());
    }

    /** Reads a job. */
    public JobResult getJob(UUID id) {
        return getJob(id, callTimeout);
    }

    public JobResult getJob(UUID id, Duration timeout) {
        Objects.requireNonNull(id, "id");
        GetJobResponse response;
        try {
            response = within(timeout).getJob(GetJobRequest.newBuilder().setId(id.toString()).build());
        } catch (StatusRuntimeException e) {
            throw Errors.wrap("get job", e, false);
        }
        return toResult(response.getJob(), false);
    }

    /** A malformed id is a broker bug, not a failed call, so not a HopperException. */
    private static JobResult toResult(Job job, boolean deduplicated) {
        UUID id;
        try {
            id = UUID.fromString(job.getId());
            // UUID.fromString is lenient ("1-1-1-1-1"); the broker only ever sends the canonical form.
            if (!id.toString().equalsIgnoreCase(job.getId())) {
                throw new IllegalArgumentException("not in canonical form");
            }
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("hopper: broker returned a malformed id \"" + job.getId() + "\"", e);
        }
        return new JobResult(id, JobState.fromProto(job.getState()), deduplicated);
    }

    /**
     * Shuts down a dialled channel, giving in-flight calls up to 5 s before cancelling them.
     * Does nothing for a client made with {@link #wrap(Channel)}.
     */
    @Override
    public void close() {
        if (owned == null) {
            return;
        }
        owned.shutdown();
        try {
            if (!owned.awaitTermination(CLOSE_GRACE.toNanos(), TimeUnit.NANOSECONDS)) {
                owned.shutdownNow();
            }
        } catch (InterruptedException e) {
            owned.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
