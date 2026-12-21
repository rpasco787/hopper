package store

import (
	"context"
	"errors"
)

// ErrNotLeader means another process holds the leadership lock: an ordinary
// outcome, not a failure. The loser retries on its next interval.
var ErrNotLeader = errors.New("store: leadership held elsewhere")

// Leadership is the singleton scheduler role, held while the database session
// lives. It is mutual exclusion, not a fencing token: a stalled process may
// still think it leads. Safety comes from the scheduler's idempotency keys and
// guarded advance (docs/semantics.md §13).
type Leadership interface {
	// Check reports whether leadership is still held. An ambiguous failure
	// is also an error: stepping down is always safe.
	Check(ctx context.Context) error

	// Release gives up the role even when it returns an error (a session that
	// may still hold the lock is destroyed). Calling it twice is safe.
	Release(ctx context.Context) error
}
