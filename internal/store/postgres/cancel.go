package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// Cancel cancels a non-terminal job (docs/semantics.md §10); a job already
// terminal is left alone and reported via TerminalStateError.
//
// Not classifyMiss (keyed on lease_id). Lease columns stay intact so the
// holding worker gets ErrCancelled rather than ErrLeaseLost.
func (s *Store) Cancel(ctx context.Context, id uuid.UUID) (store.Job, error) {
	rows, err := s.pool.Query(ctx, `
		update jobs
		set state = 'cancelled', finished_at = now(), updated_at = now()
		where id = $1 and state in ('scheduled', 'available', 'leased')
		returning `+jobColumns,
		id)
	if err != nil {
		return store.Job{}, wrap("cancel", err)
	}
	job, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[store.Job])
	switch {
	case err == nil:
		return job, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return store.Job{}, wrap("cancel", err)
	}

	state, err := s.cancelState(ctx, cancelStateSQL, id)
	if err != nil {
		return store.Job{}, err
	}
	if state == store.StateCancelled {
		// Already-cancelled is success; re-read under the standby-waiting lock (§11 item 7).
		if state, err = s.cancelState(ctx, cancelStateLockedSQL, id); err != nil {
			return store.Job{}, err
		}
	}
	if !store.Terminal(state) {
		return store.Job{}, fmt.Errorf("store: cancel: job %s changed state concurrently (now %s); retry", id, state)
	}
	return store.Job{}, &store.TerminalStateError{State: state}
}

// cancelStateLockedSQL's lock makes an already-cancelled answer wait for a standby.
var (
	cancelStateSQL       = `select state from jobs where id = $1`
	cancelStateLockedSQL = cancelStateSQL + ` for key share`
)

func (s *Store) cancelState(ctx context.Context, sql string, id uuid.UUID) (store.State, error) {
	var state store.State
	err := s.pool.QueryRow(ctx, sql, id).Scan(&state)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return "", store.ErrNotFound
	case err != nil:
		return "", wrap("cancel: classify", err)
	}
	return state, nil
}
