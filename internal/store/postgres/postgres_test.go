package postgres

import (
	"context"
	"log"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpg "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/rpasco787/hopper/internal/store"
)

// One Postgres container serves every test in this package. Tests must NOT
// call t.Parallel(): newStore truncates the shared database.
var pool *pgxpool.Pool

// dsn lets a test open a pool on another database on the same server.
var dsn string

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

	// Exit happens in the deferred func so cleanup runs on every early return.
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

	dsn, err = ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		log.Printf("connection string: %v", err)
		return
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		log.Printf("parse config: %v", err)
		return
	}
	// The lease concurrency test runs 50 goroutines; each needs its own
	// connection or they queue on the pool instead of on Postgres row locks.
	cfg.MaxConns = 60

	pool, err = pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Printf("open pool: %v", err)
		return
	}

	if err := Migrate(ctx, pool); err != nil {
		log.Printf("migrate: %v", err)
		return
	}

	code = m.Run()
}

// newStore returns a Store over the shared pool with an empty jobs table.
func newStore(t *testing.T) *Store {
	t.Helper()
	_, err := pool.Exec(context.Background(), "truncate jobs, cron_schedules")
	require.NoError(t, err)
	return New(pool)
}

// ctxT returns a 30s context so a hung query fails the test, not the package.
func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// readJob fetches every column of a row directly by id.
func readJob(t *testing.T, id uuid.UUID) store.Job {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`select `+jobColumns+` from jobs where id = $1`, id)
	require.NoError(t, err)
	j, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[store.Job])
	require.NoError(t, err)
	return j
}

func TestMigrateIsIdempotent(t *testing.T) {
	ctx := ctxT(t)

	// TestMain already migrated; every process calls Migrate on startup.
	require.NoError(t, Migrate(ctx, pool))

	var n int
	require.NoError(t, pool.QueryRow(ctx,
		"select count(*) from schema_migrations").Scan(&n))
	require.Equal(t, 3, n, "second Migrate must not re-record any migration")
}

func TestMigrateCreatedJobsTable(t *testing.T) {
	ctx := ctxT(t)
	s := newStore(t)
	require.NotNil(t, s)

	// The partial indexes are load-bearing, so assert them, not just the table.
	rows, err := pool.Query(ctx,
		`select indexname from pg_indexes where tablename = 'jobs' order by indexname`)
	require.NoError(t, err)
	defer rows.Close()

	var got []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		got = append(got, name)
	}
	require.NoError(t, rows.Err())

	require.Equal(t, []string{
		"jobs_dead_idx",
		"jobs_idem_uidx",
		"jobs_lease_idx",
		"jobs_pkey",
		"jobs_promote_idx",
		"jobs_reap_idx",
		"jobs_retention_idx",
	}, got)
}

// TestMigrateIsSafeUnderConcurrentStartup proves concurrent Migrate calls on a
// fresh database all succeed (fails without the advisory lock).
func TestMigrateIsSafeUnderConcurrentStartup(t *testing.T) {
	ctx := ctxT(t)

	// create database cannot run inside a transaction block.
	_, err := pool.Exec(ctx, "create database migrate_race")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "drop database if exists migrate_race (force)")
		require.NoError(t, err)
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.ConnConfig.Database = "migrate_race"
	cfg.MaxConns = 20

	racePool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer racePool.Close()

	const migrators = 10
	errs := make([]error, migrators)
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := range migrators {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = Migrate(ctx, racePool)
		}(i)
	}
	close(start) // release them all at once
	wg.Wait()

	for i, err := range errs {
		require.NoErrorf(t, err, "migrator %d failed", i)
	}

	var n int
	require.NoError(t, racePool.QueryRow(ctx,
		"select count(*) from schema_migrations").Scan(&n))
	require.Equal(t, 3, n, "each migration must be recorded exactly once")
}
