package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// GetJob reads one row by primary key. It is a plain read: don't base a write
// on what it returns, since nothing guards that row against concurrent change.
func (s *Store) GetJob(ctx context.Context, id uuid.UUID) (store.Job, error) {
	rows, err := s.pool.Query(ctx,
		`select `+jobColumns+` from jobs where id = $1`, id)
	if err != nil {
		return store.Job{}, wrap("get job", err)
	}
	job, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[store.Job])
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return store.Job{}, store.ErrNotFound
	case err != nil:
		return store.Job{}, wrap("get job", err)
	}
	return job, nil
}
