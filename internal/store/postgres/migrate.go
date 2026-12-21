package postgres

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// migrateLockKey is the advisory-lock id that serialises migration runs.
const migrateLockKey int64 = 7_243_015_119_421_077

// Migrate applies every unrecorded embedded migration in filename order. Safe
// to call from several processes at once.
//
// Each file and its schema_migrations row share one transaction, so a failure
// leaves no trace. The transaction-scoped advisory lock can't outlive it on a
// pooled connection.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if err := ensureMigrationsTable(ctx, pool); err != nil {
		return err
	}

	names, err := fs.Glob(migrationFS, "migrations/*.sql")
	if err != nil {
		return fmt.Errorf("store: list migrations: %w", err)
	}
	sort.Strings(names)

	for _, name := range names {
		if err := applyOne(ctx, pool, name); err != nil {
			return err
		}
	}
	return nil
}

// ensureMigrationsTable takes the lock too: concurrent "create table if not
// exists" can still fail.
func ensureMigrationsTable(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: migrate begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once Commit has succeeded

	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock($1)`, migrateLockKey); err != nil {
		return fmt.Errorf("store: migrate lock: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		create table if not exists schema_migrations (
			version    text primary key,
			applied_at timestamptz not null default now()
		)`); err != nil {
		return fmt.Errorf("store: create schema_migrations: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: create schema_migrations commit: %w", err)
	}
	return nil
}

// applyOne runs one migration file if not yet recorded.
func applyOne(ctx context.Context, pool *pgxpool.Pool, name string) error {
	sqlBytes, err := migrationFS.ReadFile(name)
	if err != nil {
		return fmt.Errorf("store: read %s: %w", name, err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: migrate %s: begin: %w", name, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once Commit has succeeded

	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock($1)`, migrateLockKey); err != nil {
		return fmt.Errorf("store: migrate %s: lock: %w", name, err)
	}

	var applied bool
	if err := tx.QueryRow(ctx,
		`select exists (select 1 from schema_migrations where version = $1)`, name,
	).Scan(&applied); err != nil {
		return fmt.Errorf("store: migrate %s: check: %w", name, err)
	}
	if applied {
		return nil // deferred Rollback releases the lock
	}

	if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
		return fmt.Errorf("store: migrate %s: apply: %w", name, err)
	}
	if _, err := tx.Exec(ctx,
		`insert into schema_migrations (version) values ($1)`, name); err != nil {
		return fmt.Errorf("store: migrate %s: record: %w", name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: migrate %s: commit: %w", name, err)
	}
	return nil
}
