package sharded

import (
	"context"
	"errors"
	"time"

	"github.com/rpasco787/hopper/internal/store"
)

// Lease visits healthy shards from a rotating start, asking each only for
// what is still missing, so the total never exceeds n (the credit invariant,
// docs/design/credit-anchored-freshness.md). Order holds only within a shard.
//
// A failing shard is skipped; it is an error only when no shard answered.
// Rows it may have leased are reaped (§11.5).
func (s *Store) Lease(ctx context.Context, queues []string, n int, leaseDur time.Duration, workerID string) ([]store.Job, error) {
	if len(queues) == 0 || n <= 0 {
		return nil, nil
	}
	var (
		got      []store.Job
		first    error
		answered bool
	)
	for _, i := range s.health.order(s.leases.start(len(s.shards)), time.Now()) {
		if len(got) >= n {
			break
		}
		jobs, err := s.shards[i].Lease(ctx, queues, n-len(got), leaseDur, workerID)
		if err != nil {
			err = s.saw(i, err)
			if ctx.Err() != nil {
				return got, ctx.Err()
			}
			if !errors.Is(err, store.ErrUnavailable) {
				s.logger.WarnContext(ctx, "lease failed on one shard; serving the others", "err", err)
			}
			if first == nil {
				first = err
			}
			continue
		}
		answered = true
		got = append(got, jobs...)
	}
	if !answered && first != nil {
		return nil, first
	}
	if len(got) == 0 {
		return nil, nil
	}
	return got, nil
}
