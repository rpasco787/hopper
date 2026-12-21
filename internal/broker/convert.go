// Package broker implements the hopper.v1 gRPC service over a store.Store.
// It holds no SQL, so it can be tested against a fake store.
package broker

import (
	"encoding/json"
	"math"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
	"github.com/rpasco787/hopper/internal/store"
)

// stateNames drives both conversion directions, so they cannot drift apart.
var stateNames = map[store.State]hopperv1.JobState{
	store.StateScheduled: hopperv1.JobState_JOB_STATE_SCHEDULED,
	store.StateAvailable: hopperv1.JobState_JOB_STATE_AVAILABLE,
	store.StateLeased:    hopperv1.JobState_JOB_STATE_LEASED,
	store.StateCompleted: hopperv1.JobState_JOB_STATE_COMPLETED,
	store.StateCancelled: hopperv1.JobState_JOB_STATE_CANCELLED,
	store.StateDead:      hopperv1.JobState_JOB_STATE_DEAD,
}

func stateToProto(s store.State) (hopperv1.JobState, error) {
	p, ok := stateNames[s]
	if !ok {
		// An error, not UNSPECIFIED, so a job never arrives stateless.
		return 0, status.Errorf(codes.Internal, "unknown job state %q", s)
	}
	return p, nil
}

func stateFromProto(p hopperv1.JobState) (store.State, error) {
	for s, v := range stateNames {
		if v == p {
			return s, nil
		}
	}
	return "", status.Errorf(codes.InvalidArgument, "unknown job state %v", p)
}

// nullableTime maps nil to nil: timestamppb.New(zero) would be a real instant
// in year 1.
func nullableTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func jobToProto(j store.Job) (*hopperv1.Job, error) {
	state, err := stateToProto(j.State)
	if err != nil {
		return nil, err
	}
	p := &hopperv1.Job{
		Id:             j.ID.String(),
		Queue:          j.Queue,
		Payload:        j.Payload,
		State:          state,
		Priority:       int32(j.Priority),
		RunAt:          timestamppb.New(j.RunAt),
		Attempts:       j.Attempts,
		MaxAttempts:    j.MaxAttempts,
		LeasedBy:       j.LeasedBy,
		LeasedAt:       nullableTime(j.LeasedAt),
		LeaseExpires:   nullableTime(j.LeaseExpires),
		IdempotencyKey: j.IdempotencyKey,
		LastError:      j.LastError,
		CreatedAt:      timestamppb.New(j.CreatedAt),
		UpdatedAt:      timestamppb.New(j.UpdatedAt),
		FinishedAt:     nullableTime(j.FinishedAt),
	}
	if j.LeaseID != nil {
		s := j.LeaseID.String()
		p.LeaseId = &s
	}
	return p, nil
}

// specToParams validates and converts; every failure is already a gRPC status.
// Validation is deliberately thin (wire types wider than columns, JSON
// syntax); the rest is the store's, so the rules don't drift apart.
func specToParams(spec *hopperv1.JobSpec) (store.EnqueueParams, error) {
	var zero store.EnqueueParams
	if spec == nil {
		return zero, status.Error(codes.InvalidArgument, "job is required")
	}
	if spec.GetQueue() == "" {
		return zero, status.Error(codes.InvalidArgument, "queue is required")
	}
	// Syntax only: jsonb's extra Unicode/numeric limits stay database errors,
	// outside batch prevalidation's guarantee.
	if len(spec.GetPayload()) > 0 && !json.Valid(spec.GetPayload()) {
		return zero, status.Error(codes.InvalidArgument, "payload must be valid JSON")
	}
	if p := spec.GetPriority(); p > math.MaxInt16 || p < math.MinInt16 {
		return zero, status.Errorf(codes.InvalidArgument,
			"priority %d is out of range (%d..%d)", p, math.MinInt16, math.MaxInt16)
	}
	if spec.GetMaxAttempts() < 0 {
		return zero, status.Errorf(codes.InvalidArgument,
			"max_attempts %d must not be negative", spec.GetMaxAttempts())
	}

	p := store.EnqueueParams{
		Queue:          spec.GetQueue(),
		Payload:        spec.GetPayload(),
		Priority:       int16(spec.GetPriority()),
		MaxAttempts:    spec.GetMaxAttempts(),
		IdempotencyKey: spec.IdempotencyKey,
	}
	// An absent run_at stays zero so Enqueue uses the database's now().
	if ts := spec.GetRunAt(); ts != nil {
		if err := ts.CheckValid(); err != nil {
			return zero, status.Error(codes.InvalidArgument, "run_at is invalid")
		}
		p.RunAt = ts.AsTime()
	}
	return p, nil
}

func parseID(field, s string) (uuid.UUID, error) {
	if s == "" {
		return uuid.UUID{}, status.Errorf(codes.InvalidArgument, "%s is required", field)
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.UUID{}, status.Errorf(codes.InvalidArgument, "%s is not a uuid: %v", field, err)
	}
	return id, nil
}
