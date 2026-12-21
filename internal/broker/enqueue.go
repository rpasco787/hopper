package broker

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
	"github.com/rpasco787/hopper/internal/store"
)

// maxBatchSize bounds one EnqueueBatch's write loop; not a correctness limit.
const maxBatchSize = 1000

func (s *Service) Enqueue(ctx context.Context, req *hopperv1.EnqueueRequest) (*hopperv1.EnqueueResponse, error) {
	params, err := specToParams(req.GetJob())
	if err != nil {
		return nil, err
	}
	job, inserted, err := s.store.Enqueue(ctx, params)
	if err != nil {
		return nil, s.fail(ctx, "Enqueue", err)
	}
	p, err := jobToProto(job)
	if err != nil {
		return nil, s.fail(ctx, "Enqueue", err)
	}
	s.cfg.Logger.DebugContext(ctx, "job enqueued",
		"job_id", job.ID.String(), "queue", job.Queue, "deduplicated", !inserted)
	s.announceIfLeasable(job, inserted)
	return &hopperv1.EnqueueResponse{Job: p, Deduplicated: !inserted}, nil
}

// EnqueueBatch is not atomic: a validation failure writes nothing, but a later
// failure can leave a committed prefix, or any subset over a
// store.BatchEnqueuer (docs/semantics.md §8).
func (s *Service) EnqueueBatch(ctx context.Context, req *hopperv1.EnqueueBatchRequest) (*hopperv1.EnqueueBatchResponse, error) {
	specs := req.GetJobs()
	switch {
	case len(specs) == 0:
		return nil, status.Error(codes.InvalidArgument, "jobs is required")
	case len(specs) > maxBatchSize:
		return nil, status.Errorf(codes.InvalidArgument,
			"batch of %d exceeds the limit of %d", len(specs), maxBatchSize)
	}

	params := make([]store.EnqueueParams, len(specs))
	for i, spec := range specs {
		p, err := specToParams(spec)
		if err != nil {
			s.cfg.Logger.DebugContext(ctx, "enqueue batch rejected",
				"index", i, "code", codes.InvalidArgument.String())
			return nil, status.Errorf(codes.InvalidArgument, "jobs[%d]: %v", i, status.Convert(err).Message())
		}
		params[i] = p
	}
	if be, ok := s.store.(store.BatchEnqueuer); ok {
		return s.enqueueMany(ctx, be, params)
	}

	results := make([]*hopperv1.EnqueueResponse, 0, len(params))
	for i, p := range params {
		job, inserted, err := s.store.Enqueue(ctx, p)
		if err != nil {
			// The items before this one stay enqueued; log how far we got.
			s.cfg.Logger.ErrorContext(ctx, "enqueue batch failed part way",
				"index", i, "enqueued", len(results), "of", len(params), "err", err)
			return nil, s.fail(ctx, "EnqueueBatch", err)
		}
		proto, err := jobToProto(job)
		if err != nil {
			return nil, s.fail(ctx, "EnqueueBatch", err)
		}
		s.cfg.Logger.DebugContext(ctx, "job enqueued",
			"job_id", job.ID.String(), "queue", job.Queue, "deduplicated", !inserted)
		s.announceIfLeasable(job, inserted)
		results = append(results, &hopperv1.EnqueueResponse{Job: proto, Deduplicated: !inserted})
	}
	return &hopperv1.EnqueueBatchResponse{Results: results}, nil
}

// enqueueMany is EnqueueBatch over a store.BatchEnqueuer; items committed
// before a failure are still announced.
func (s *Service) enqueueMany(ctx context.Context, be store.BatchEnqueuer, params []store.EnqueueParams) (*hopperv1.EnqueueBatchResponse, error) {
	results, err := be.EnqueueMany(ctx, params)
	done := 0
	for _, r := range results {
		if r.Done {
			done++
			s.announceIfLeasable(r.Job, r.Inserted)
		}
	}
	if err == nil && len(results) != len(params) {
		err = fmt.Errorf("broker: the store returned %d results for %d jobs", len(results), len(params))
	}
	if err != nil {
		s.cfg.Logger.ErrorContext(ctx, "enqueue batch failed part way", "enqueued", done, "of", len(params), "err", err)
		return nil, s.fail(ctx, "EnqueueBatch", err)
	}
	out := make([]*hopperv1.EnqueueResponse, len(results))
	for i, r := range results {
		p, err := jobToProto(r.Job)
		if err != nil {
			return nil, s.fail(ctx, "EnqueueBatch", err)
		}
		s.cfg.Logger.DebugContext(ctx, "job enqueued",
			"job_id", r.Job.ID.String(), "queue", r.Job.Queue, "deduplicated", !r.Inserted)
		out[i] = &hopperv1.EnqueueResponse{Job: p, Deduplicated: !r.Inserted}
	}
	return &hopperv1.EnqueueBatchResponse{Results: out}, nil
}

// announceIfLeasable wakes the queue's streams if the job became leasable.
func (s *Service) announceIfLeasable(job store.Job, inserted bool) {
	if inserted && job.State == store.StateAvailable {
		if s.cfg.Wakeups == nil {
			// Local-only services have no announcer to drain pending queues.
			s.wakes.wake(job.Queue)
		} else {
			s.wakes.announce(job.Queue)
		}
	}
}
