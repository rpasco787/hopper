package postgres

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rpasco787/hopper/internal/store"
)

// schedulerLockKey is the advisory-lock id for the scheduler role.
const schedulerLockKey int64 = 7_243_015_119_421_078

// discard closes conn instead of pooling it. Use it whenever the session may
// still hold the lock; only closing the session drops it.
func discard(conn *pgxpool.Conn) {
	raw := conn.Hijack()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = raw.Close(ctx)
}

// TryLeadership takes a session-scoped advisory lock on a connection held out
// of the pool for the whole term.
//
// The server enforces ttl via idle_session_timeout, dropping the lock even if
// this process is unreachable. It is set only after winning, so a losing
// attempt returns a clean session to the pool.
func (s *Store) TryLeadership(ctx context.Context, ttl time.Duration) (store.Leadership, error) {
	if ttl < time.Millisecond {
		return nil, fmt.Errorf("store: leadership: ttl %s is under a millisecond", ttl)
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, wrap("leadership: acquire connection", err)
	}
	var won bool
	if err := conn.QueryRow(ctx, `select pg_try_advisory_lock($1)`, schedulerLockKey).Scan(&won); err != nil {
		// The server may have taken the lock anyway.
		discard(conn)
		return nil, wrap("leadership", err)
	}
	if !won {
		conn.Release() // no lock was taken; the session is clean
		return nil, store.ErrNotLeader
	}
	if _, err := conn.Exec(ctx, `select set_config('idle_session_timeout', $1, false)`,
		strconv.FormatInt(ttl.Milliseconds(), 10)); err != nil {
		discard(conn) // it holds the lock; ending the session drops it
		return nil, wrap("leadership: set idle_session_timeout", err)
	}
	return &leadership{conn: conn}, nil
}

// leadership is a held advisory lock pinned to one connection.
type leadership struct {
	conn *pgxpool.Conn

	mu       sync.Mutex
	released bool
}

// Check is a liveness probe: a live session proves the lock is held. Any
// failure counts as loss, since stepping down is always safe. It also keeps
// the session clear of the idle timeout.
func (l *leadership) Check(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return store.ErrNotLeader
	}
	var one int
	if err := l.conn.QueryRow(ctx, `select 1`).Scan(&one); err != nil {
		return wrap("leadership check", err)
	}
	return nil
}

// Release gives up the role even on error, discarding the connection if the
// unlock can't be confirmed. Safe to call twice.
func (l *leadership) Release(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true

	var unlocked bool
	err := l.conn.QueryRow(ctx, `select pg_advisory_unlock($1)`, schedulerLockKey).Scan(&unlocked)
	switch {
	case err != nil:
		discard(l.conn)
		return wrap("leadership release", err)
	case !unlocked:
		// Should be impossible; don't trust this session further.
		discard(l.conn)
		return fmt.Errorf("store: leadership release: session did not hold the lock")
	}
	// Otherwise PostgreSQL would end this session after ttl idle in the pool.
	if _, err := l.conn.Exec(ctx, `reset idle_session_timeout`); err != nil {
		discard(l.conn)
		return nil
	}
	l.conn.Release()
	return nil
}
