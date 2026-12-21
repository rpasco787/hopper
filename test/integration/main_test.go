// Package integration runs the broker against a real Postgres. It is separate
// from internal/broker so that package's fake-store tests stay Docker-free.
package integration

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpg "github.com/testcontainers/testcontainers-go/modules/postgres"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	hopperv1 "github.com/rpasco787/hopper/gen/hopper/v1"
	"github.com/rpasco787/hopper/internal/broker"
	"github.com/rpasco787/hopper/internal/store"
	"github.com/rpasco787/hopper/internal/store/postgres"
	"github.com/rpasco787/hopper/internal/sweep"
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx := context.Background()

	ctr, err := tcpg.Run(ctx, "postgres:16-alpine",
		tcpg.WithDatabase("hopper"),
		tcpg.WithUsername("hopper"),
		tcpg.WithPassword("hopper"),
		tcpg.BasicWaitStrategies(),
	)
	if err != nil {
		log.Fatalf("start postgres: %v", err)
	}

	code := 1
	defer func() {
		if pool != nil {
			pool.Close()
		}
		if err := testcontainers.TerminateContainer(ctr); err != nil {
			log.Printf("terminate container: %v", err)
		}
		os.Exit(code)
	}()

	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		log.Printf("connection string: %v", err)
		return
	}
	pool, err = pgxpool.New(ctx, dsn)
	if err != nil {
		log.Printf("open pool: %v", err)
		return
	}
	if err := postgres.Migrate(ctx, pool); err != nil {
		log.Printf("migrate: %v", err)
		return
	}

	code = m.Run()
}

// newClient serves a real broker over the real store and returns a client. It
// truncates first, so tests must not call t.Parallel(). No sweep loops run;
// tests call the reaper or promoter directly.
func newClient(t *testing.T) hopperv1.HopperServiceClient {
	t.Helper()
	return newClientFor(t, postgres.New(pool))
}

// newClientFor is newClient over a caller-supplied store.
func newClientFor(t *testing.T, st store.Store) hopperv1.HopperServiceClient {
	t.Helper()
	return newClientAt(t, startBroker(t, st))
}

// newClientAt dials a running broker without truncating; use it for extra
// clients, since a second newClientFor would wipe the first one's fixtures.
func newClientAt(t *testing.T, addr string) hopperv1.HopperServiceClient {
	t.Helper()

	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return hopperv1.NewHopperServiceClient(conn)
}

// startBroker truncates, serves a broker over st and returns its address.
// Cleanup requires a clean Shutdown, even with streams left open.
func startBroker(t *testing.T, st store.Store) string {
	t.Helper()
	return startBrokerWithConfig(t, st, broker.Config{
		LeaseDuration: 30 * time.Second,
		PollInterval:  10 * time.Millisecond,
	})
}

func startBrokerWithConfig(t *testing.T, st store.Store, cfg broker.Config) string {
	t.Helper()

	_, err := pool.Exec(context.Background(), "truncate jobs, cron_schedules")
	require.NoError(t, err)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	cfg = confirmationConfig(t, st, cfg)

	srv := broker.NewServer(st, cfg)
	go func() { _ = srv.Serve(lis) }()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, srv.Shutdown(ctx))
	})
	return lis.Addr().String()
}

// maintenanceRun owns a sweep loop; cleanup joins it before the next test truncates.
type maintenanceRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	err    error
}

func startMaintenance(t *testing.T, loop *sweep.Loop) *maintenanceRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &maintenanceRun{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		err := loop.Run(ctx)
		r.mu.Lock()
		r.err = err
		r.mu.Unlock()
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
			r.mu.Lock()
			err := r.err
			r.mu.Unlock()
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("maintenance loop %q stopped: %v", loop.Name, err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("maintenance loop %q did not stop", loop.Name)
		}
	})
	return r
}
