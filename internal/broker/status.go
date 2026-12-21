package broker

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rpasco787/hopper/internal/store"
)

// toStatus maps a store error to a gRPC status (docs/semantics.md §5).
// Existing statuses pass through. ErrLeaseLost is Aborted, not
// FailedPrecondition; ErrCancelled is not Canceled, which retry interceptors
// read as the caller cancelling.
func toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case status.Code(err) != codes.Unknown:
		return err
	case errors.Is(err, store.ErrNotFound):
		return status.Error(codes.NotFound, "job not found")
	case errors.Is(err, store.ErrLeaseLost):
		return status.Error(codes.Aborted, "lease lost")
	case errors.Is(err, store.ErrCancelled):
		return status.Error(codes.FailedPrecondition, "job cancelled")
	case errors.Is(err, store.ErrTerminal):
		// The message carries the job's state.
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, store.ErrUnavailable):
		// The call may have taken effect; Ack, Nack and Heartbeat are idempotent.
		return status.Error(codes.Unavailable, "database unavailable")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "cancelled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	default:
		return status.Error(codes.Internal, "internal error")
	}
}
