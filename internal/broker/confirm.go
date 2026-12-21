package broker

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/rpasco787/hopper/internal/store"
)

// batcherFor is the batcher index for id's shard, or -1 if id names no shard.
func (s *Service) batcherFor(id uuid.UUID) int {
	if s.router == nil {
		return 0
	}
	i, err := s.router.ShardOf(id)
	if err != nil {
		return -1
	}
	return i
}

// ack confirms through the shard's batcher, or directly when there is none. A
// pair the batch didn't apply (store.ErrNotApplied) falls back to a one-row
// Ack, so a locked row waits alone. Returns only after commit
func (s *Service) ack(ctx context.Context, id, leaseID uuid.UUID) error {
	if i := s.batcherFor(id); s.acks != nil && i >= 0 {
		err := s.acks[i].do(ctx, store.LeaseRef{ID: id, LeaseID: leaseID})
		if !errors.Is(err, store.ErrNotApplied) {
			return err
		}
	}
	return s.store.Ack(ctx, id, leaseID)
}

// extend is ack's counterpart for heartbeats.
func (s *Service) extend(ctx context.Context, id, leaseID uuid.UUID, dur time.Duration) error {
	if i := s.batcherFor(id); s.extends != nil && i >= 0 {
		err := s.extends[i].do(ctx, store.Extension{LeaseRef: store.LeaseRef{ID: id, LeaseID: leaseID}, Duration: dur})
		if !errors.Is(err, store.ErrNotApplied) {
			return err
		}
	}
	return s.store.ExtendLease(ctx, id, leaseID, dur)
}

// waitConfirmations returns once no confirmation statement is running.
func (s *Service) waitConfirmations(ctx context.Context) error {
	for _, b := range s.acks {
		if err := b.wait(ctx); err != nil {
			return err
		}
	}
	for _, b := range s.extends {
		if err := b.wait(ctx); err != nil {
			return err
		}
	}
	return nil
}
