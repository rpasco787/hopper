package postgres

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/rpasco787/hopper/internal/store"
)

func batchCalls(s *Store, ref store.LeaseRef) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"AckMany": func(ctx context.Context) error { return s.AckMany(ctx, []store.LeaseRef{ref})[0] },
		"ExtendLeaseMany": func(ctx context.Context) error {
			return s.ExtendLeaseMany(ctx, []store.Extension{{LeaseRef: ref, Duration: 30 * time.Second}})[0]
		},
	}
}

// silentServer accepts connections and never answers, like a stopped container.
func silentServer(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var mu sync.Mutex
	var held []net.Conn
	t.Cleanup(func() {
		_ = lis.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			_ = c.Close()
		}
	})
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	return lis.Addr().String()
}

// heldPool is a one-connection pool whose connection is held for the whole test.
func heldPool(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.MaxConns = 1
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	c, err := p.Acquire(ctx)
	require.NoError(t, err)
	t.Cleanup(c.Release)
	return p
}

// TestABatchWhoseDialHangsAnswersUnavailableWithinTheBound: a batch flight is
// freed at the acquire bound, not the 5 s connect timeout (docs/semantics.md §11.3).
func TestABatchWhoseDialHangsAnswersUnavailableWithinTheBound(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://hopper@" + silentServer(t) + "/hopper?sslmode=disable&connect_timeout=5")
	require.NoError(t, err)
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	ref := store.LeaseRef{ID: uuid.New(), LeaseID: uuid.New()}

	for name, call := range batchCalls(New(p), ref) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			start := time.Now()
			err := call(ctx)
			took := time.Since(start)
			require.ErrorIs(t, err, store.ErrUnavailable)
			require.Less(t, took, 2*time.Second, "a hung dial frees the batch at the bound, not after %s", took)
		})
	}
}

// TestABatchWithNoConnectionFreeAnswersUnavailableWithinTheBound: an exhausted
// pool answers UNAVAILABLE at the bound and applies nothing.
func TestABatchWithNoConnectionFreeAnswersUnavailableWithinTheBound(t *testing.T) {
	ctx := ctxT(t)
	shared := newStore(t)
	ref := leasedRef(t, ctx, shared, "q")
	s := New(heldPool(t, ctx))

	for name, call := range batchCalls(s, ref) {
		t.Run(name, func(t *testing.T) {
			callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			start := time.Now()
			err := call(callCtx)
			require.ErrorIs(t, err, store.ErrUnavailable)
			require.Less(t, time.Since(start), 2*time.Second)
			require.Equal(t, store.StateLeased, stateOf(t, ctx, shared, ref.ID), "nothing was sent, so nothing was applied")
		})
	}
}

// TestACallerDeadlineInsideTheBoundStaysTheCallers: a caller deadline before
// the bound comes back as the caller's own error, not UNAVAILABLE.
func TestACallerDeadlineInsideTheBoundStaysTheCallers(t *testing.T) {
	ctx := ctxT(t)
	shared := newStore(t)
	ref := leasedRef(t, ctx, shared, "q")
	s := New(heldPool(t, ctx))

	for name, call := range batchCalls(s, ref) {
		t.Run(name, func(t *testing.T) {
			callCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			err := call(callCtx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NotErrorIs(t, err, store.ErrUnavailable)
		})
	}
}
