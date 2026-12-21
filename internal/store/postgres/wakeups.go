package postgres

import (
	"context"

	"github.com/rpasco787/hopper/internal/store"
)

// availableChannel is the NOTIFY channel; the payload is a queue name.
const availableChannel = "hopper_available"

var _ store.Wakeups = (*Store)(nil)

// Announce sends one notification per queue, in one statement. Postgres
// delivers on commit to every listener, this process's own included.
//
// Each NOTIFY takes a server-wide lock at commit, so callers should batch
// rather than announce per job (the broker coalesces; see internal/broker).
func (s *Store) Announce(ctx context.Context, queues []string) error {
	if len(queues) == 0 {
		return nil
	}
	if _, err := s.pool.Exec(ctx,
		`select pg_notify($1, q) from unnest($2::text[]) as q`, availableChannel, queues); err != nil {
		return wrap("announce", err)
	}
	return nil
}

// Listen holds one pool connection, LISTENs on it, and reports every
// notification until ctx ends or the session fails.
//
// The connection is closed, never returned: a released LISTEN session would
// keep queueing notifications for the next borrower, and an interrupted
// WaitForNotification leaves it unusable.
func (s *Store) Listen(ctx context.Context, wake func(queue string)) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return wrap("listen: acquire connection", err)
	}
	defer discard(conn)
	if _, err := conn.Exec(ctx, "listen "+availableChannel); err != nil {
		return wrap("listen", err)
	}
	wake("")
	for {
		n, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return wrap("listen", err)
		}
		wake(n.Payload)
	}
}
