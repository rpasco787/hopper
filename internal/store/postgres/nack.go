package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// Nack records a failed attempt: dead when attempts >= max_attempts, otherwise
// scheduled with backoff. The FOR UPDATE keeps the reaper off the row, and the
// delay comes from the shared store.RetryPolicy.
func (s *Store) Nack(ctx context.Context, id, leaseID uuid.UUID, errMsg string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return wrap("nack: begin", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once Commit has succeeded

	var (
		queue                 string
		attempts, maxAttempts int32
	)
	err = tx.QueryRow(ctx, `
		select queue, attempts, max_attempts from jobs
		where id = $1 and lease_id = $2 and state = 'leased'
		for update`,
		id, leaseID,
	).Scan(&queue, &attempts, &maxAttempts)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// A nack that already applied left the row scheduled or dead: success.
		_ = tx.Rollback(ctx)
		return s.classifyMiss(ctx, id, leaseID, store.StateScheduled, store.StateDead)
	case err != nil:
		return wrap("nack: select", err)
	}

	dead, err := s.failLeased(ctx, tx, id, attempts, maxAttempts, errMsg)
	if err != nil {
		return wrap("nack", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return wrap("nack: commit", err)
	}
	s.obs.Nacked(queue, dead)
	return nil
}

// failLeased applies the retry policy to a row the caller locked FOR UPDATE in
// tx. The WHERE is id-only because the row lock is what protects it.
func (s *Store) failLeased(ctx context.Context, tx pgx.Tx, id uuid.UUID, attempts, maxAttempts int32, errMsg string) (bool, error) {
	dead := attempts >= maxAttempts
	var err error
	if dead {
		_, err = tx.Exec(ctx, `
			update jobs
			set state = 'dead', finished_at = now(), last_error = $2, updated_at = now()
			where id = $1`,
			id, errMsg)
	} else {
		_, err = tx.Exec(ctx, `
			update jobs
			set state = 'scheduled', run_at = now() + $2::interval, last_error = $3, updated_at = now()
			where id = $1`,
			id, s.retry.Delay(attempts), errMsg)
	}
	if err != nil {
		return false, fmt.Errorf("update: %w", err)
	}
	return dead, nil
}
