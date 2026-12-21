package broker

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rpasco787/hopper/internal/store"
)

// TestToStatus checks the docs/semantics.md §5 error-to-code mapping.
func TestToStatus(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{"nil", nil, codes.OK},
		{"not found", store.ErrNotFound, codes.NotFound},
		{"wrapped not found", fmt.Errorf("store: ack: %w", store.ErrNotFound), codes.NotFound},
		{"lease lost", store.ErrLeaseLost, codes.Aborted},
		{"job cancelled", store.ErrCancelled, codes.FailedPrecondition},
		{"terminal", &store.TerminalStateError{State: store.StateDead}, codes.FailedPrecondition},
		{"context cancelled", context.Canceled, codes.Canceled},
		{"deadline", context.DeadlineExceeded, codes.DeadlineExceeded},
		// Unavailable only via store.ErrUnavailable, never by string matching.
		{"unknown", errors.New("connection refused"), codes.Internal},
		{"database unavailable", fmt.Errorf("store: ack: %w: %w", store.ErrUnavailable, errors.New("dial tcp: connection refused")), codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := toStatus(tc.err)
			require.Equal(t, tc.want, status.Code(got))
			if tc.want == codes.OK {
				require.NoError(t, got)
			}
		})
	}
}

// Internal carries no detail of the underlying error.
func TestToStatusDoesNotLeakInternals(t *testing.T) {
	err := toStatus(fmt.Errorf("store: ack: %w",
		errors.New(`ERROR: relation "jobs" does not exist (SQLSTATE 42P01)`)))
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotContains(t, err.Error(), "SQLSTATE")
	require.NotContains(t, err.Error(), "jobs")
}

// Existing statuses, wrapped or not, pass through unchanged.
func TestToStatusPassesThroughExistingStatuses(t *testing.T) {
	in := status.Error(codes.InvalidArgument, "queue is required")
	require.Equal(t, codes.InvalidArgument, status.Code(toStatus(in)))
	require.Equal(t, codes.InvalidArgument,
		status.Code(toStatus(fmt.Errorf("broker: enqueue: %w", in))))
}
