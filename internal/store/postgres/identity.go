package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/rpasco787/hopper/internal/store"
)

// ShardMismatchError means a database already records a different shard
// number or count than the broker was configured with.
type ShardMismatchError struct {
	Shard, Shards         int // this broker's configuration
	HeldShard, HeldShards int // what the database recorded first
}

func (e *ShardMismatchError) Error() string {
	return fmt.Sprintf("store: this database is shard %d of %d, but the broker was configured to use it as shard %d of %d: "+
		"list the DSNs in their original order, and don't change the shard count (resharding is not supported)",
		e.HeldShard, e.HeldShards, e.Shard, e.Shards)
}

// ClaimShard records this database as shard of shards, or checks that it
// already does. Two statements: a select in the insert's snapshot could miss a
// concurrent claimer's commit.
func (s *Store) ClaimShard(ctx context.Context, shard, shards int) error {
	if shards < 1 || shards > store.MaxShards || shard < 0 || shard >= shards {
		return fmt.Errorf("store: claim shard: %d of %d is not a shard", shard, shards)
	}
	if _, err := s.pool.Exec(ctx,
		`insert into shard_identity (shard, shards) values ($1, $2) on conflict (singleton) do nothing`,
		shard, shards); err != nil {
		return wrap("claim shard", err)
	}
	var held, heldOf int
	if err := s.pool.QueryRow(ctx, `select shard, shards from shard_identity`).Scan(&held, &heldOf); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("store: claim shard: the row was deleted under us")
		}
		return wrap("claim shard", err)
	}
	if held != shard || heldOf != shards {
		return &ShardMismatchError{Shard: shard, Shards: shards, HeldShard: held, HeldShards: heldOf}
	}
	return nil
}

// AppliedMigrations lists the recorded migrations in order.
func (s *Store) AppliedMigrations(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `select version from schema_migrations order by version`)
	if err != nil {
		return nil, wrap("applied migrations", err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, wrap("applied migrations", err)
	}
	return got, nil
}
