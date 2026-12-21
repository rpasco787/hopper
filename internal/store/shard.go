package store

import (
	"context"
	"errors"
	"hash/fnv"

	"github.com/google/uuid"
)

// MaxShards is the most databases a deployment can use: a job's shard is one
// byte of its ID (docs/design/sharding.md).
const MaxShards = 256

// shardByte is the ID byte naming the shard: the first wholly random byte of
// google/uuid's UUIDv7, so stamping it keeps a process's IDs ordered.
const shardByte = 9

// StampShard returns id with its shard byte set to shard.
func StampShard(id uuid.UUID, shard int) uuid.UUID {
	id[shardByte] = byte(shard)
	return id
}

// ShardOf names the shard holding id. With one shard it is 0 without reading
// the ID. A byte naming no shard is ErrNotFound.
func ShardOf(id uuid.UUID, shards int) (int, error) {
	if shards <= 1 {
		return 0, nil
	}
	i := int(id[shardByte])
	if i >= shards {
		return 0, ErrNotFound
	}
	return i, nil
}

// KeyShard is the shard a keyed job lives on: FNV-1a 64 of queue, a zero byte
// and key, modulo shards. Frozen: changing it is resharding.
func KeyShard(queue, key string, shards int) int {
	if shards <= 1 {
		return 0
	}
	h := fnv.New64a()
	h.Write([]byte(queue))
	h.Write([]byte{0})
	h.Write([]byte(key))
	return int(h.Sum64() % uint64(shards))
}

// ErrNotSent marks an ErrUnavailable failure where nothing reached the
// database, so the call is safe to repeat anywhere.
var ErrNotSent = errors.New("store: nothing was sent")

// ShardRouter is implemented by sharded stores, so the broker can batch per shard.
type ShardRouter interface {
	Shards() int
	// ShardOf names the shard holding id, or ErrNotFound.
	ShardOf(id uuid.UUID) (int, error)
}

// EnqueueResult is one item's outcome from EnqueueMany.
type EnqueueResult struct {
	Job      Job
	Inserted bool
	// Done reports that this item committed (inserted or deduplicated).
	Done bool
}

// BatchEnqueuer is implemented by stores that enqueue batches natively.
type BatchEnqueuer interface {
	// EnqueueMany enqueues each item as Enqueue would, one result per input in
	// order. Not atomic: on error, items with Done set committed (not
	// necessarily a prefix).
	EnqueueMany(ctx context.Context, ps []EnqueueParams) ([]EnqueueResult, error)
}
