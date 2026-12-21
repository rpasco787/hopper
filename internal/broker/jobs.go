package broker

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
	"github.com/rpasco787/hopper/internal/store"
)

// leaseDuration resolves a wire duration; zero or absent means the default.
func (s *Service) leaseDuration(d *durationpb.Duration) (time.Duration, error) {
	if d == nil {
		return s.cfg.LeaseDuration, nil
	}
	if err := d.CheckValid(); err != nil {
		return 0, status.Error(codes.InvalidArgument, "lease_duration is invalid")
	}
	got := d.AsDuration()
	// AsDuration saturates on overflow; require an exact round trip.
	back := durationpb.New(got)
	if back.Seconds != d.Seconds || back.Nanos != d.Nanos {
		return 0, status.Error(codes.InvalidArgument, "lease_duration exceeds Go duration range")
	}
	switch {
	case got == 0:
		return s.cfg.LeaseDuration, nil
	case got < 0:
		return 0, status.Errorf(codes.InvalidArgument, "lease_duration %s must be positive", got)
	}
	return got, nil
}

func leaseKeyed(id, leaseID string) (uuid.UUID, uuid.UUID, error) {
	jobID, err := parseID("id", id)
	if err != nil {
		return uuid.UUID{}, uuid.UUID{}, err
	}
	lease, err := parseID("lease_id", leaseID)
	if err != nil {
		return uuid.UUID{}, uuid.UUID{}, err
	}
	return jobID, lease, nil
}

func (s *Service) Ack(ctx context.Context, req *hopperv1.AckRequest) (*hopperv1.AckResponse, error) {
	id, leaseID, err := leaseKeyed(req.GetId(), req.GetLeaseId())
	if err != nil {
		return nil, s.fail(ctx, "Ack", err, "job_id", req.GetId(), "lease_id", req.GetLeaseId())
	}
	if err := s.ack(ctx, id, leaseID); err != nil {
		return nil, s.fail(ctx, "Ack", err, "job_id", id.String(), "lease_id", leaseID.String())
	}
	s.cfg.Logger.DebugContext(ctx, "job acked", "job_id", id.String(), "lease_id", leaseID.String())
	return &hopperv1.AckResponse{}, nil
}

func (s *Service) Nack(ctx context.Context, req *hopperv1.NackRequest) (*hopperv1.NackResponse, error) {
	id, leaseID, err := leaseKeyed(req.GetId(), req.GetLeaseId())
	if err != nil {
		return nil, s.fail(ctx, "Nack", err, "job_id", req.GetId(), "lease_id", req.GetLeaseId())
	}
	// The error string is stored as is: it is the DLQ reader's one clue.
	if err := s.store.Nack(ctx, id, leaseID, req.GetError()); err != nil {
		return nil, s.fail(ctx, "Nack", err, "job_id", id.String(), "lease_id", leaseID.String())
	}
	s.cfg.Logger.DebugContext(ctx, "job nacked", "job_id", id.String(), "lease_id", leaseID.String())
	return &hopperv1.NackResponse{}, nil
}

// Heartbeat is ExtendLease on the wire (docs/semantics.md §4); any error means the lease is lost.
func (s *Service) Heartbeat(ctx context.Context, req *hopperv1.HeartbeatRequest) (*hopperv1.HeartbeatResponse, error) {
	id, leaseID, err := leaseKeyed(req.GetId(), req.GetLeaseId())
	if err != nil {
		return nil, s.fail(ctx, "Heartbeat", err, "job_id", req.GetId(), "lease_id", req.GetLeaseId())
	}
	dur, err := s.leaseDuration(req.GetLeaseDuration())
	if err != nil {
		return nil, s.fail(ctx, "Heartbeat", err, "job_id", id.String(), "lease_id", leaseID.String())
	}
	if err := s.extend(ctx, id, leaseID, dur); err != nil {
		return nil, s.fail(ctx, "Heartbeat", err, "job_id", id.String(), "lease_id", leaseID.String())
	}
	return &hopperv1.HeartbeatResponse{}, nil
}

// Cancel is idempotent (docs/semantics.md §10): an already-cancelled job
// succeeds with already_cancelled. Completed and dead jobs still fail.
func (s *Service) Cancel(ctx context.Context, req *hopperv1.CancelRequest) (*hopperv1.CancelResponse, error) {
	id, err := parseID("id", req.GetId())
	if err != nil {
		return nil, s.fail(ctx, "Cancel", err, "job_id", req.GetId())
	}

	job, err := s.store.Cancel(ctx, id)
	if err != nil {
		var terminal *store.TerminalStateError
		if !errors.As(err, &terminal) || terminal.State != store.StateCancelled {
			return nil, s.fail(ctx, "Cancel", err, "job_id", id.String())
		}
		// Already cancelled: read the row for the response. NotFound here means
		// retention deleted it in between, a real NotFound.
		job, err = s.store.GetJob(ctx, id)
		if err != nil {
			return nil, s.fail(ctx, "Cancel", err, "job_id", id.String())
		}
		p, err := jobToProto(job)
		if err != nil {
			return nil, s.fail(ctx, "Cancel", err, "job_id", id.String())
		}
		return &hopperv1.CancelResponse{Job: p, AlreadyCancelled: true}, nil
	}

	p, err := jobToProto(job)
	if err != nil {
		return nil, s.fail(ctx, "Cancel", err, "job_id", id.String())
	}
	return &hopperv1.CancelResponse{Job: p}, nil
}

func (s *Service) GetJob(ctx context.Context, req *hopperv1.GetJobRequest) (*hopperv1.GetJobResponse, error) {
	id, err := parseID("id", req.GetId())
	if err != nil {
		return nil, s.fail(ctx, "GetJob", err, "job_id", req.GetId())
	}
	job, err := s.store.GetJob(ctx, id)
	if err != nil {
		return nil, s.fail(ctx, "GetJob", err, "job_id", id.String())
	}
	p, err := jobToProto(job)
	if err != nil {
		return nil, s.fail(ctx, "GetJob", err, "job_id", id.String())
	}
	return &hopperv1.GetJobResponse{Job: p}, nil
}
