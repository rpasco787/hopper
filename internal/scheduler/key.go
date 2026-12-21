package scheduler

import "time"

// IdempotencyKey is the dedup key for one tick of one schedule
// (docs/semantics.md §8). It always uses six fractional digits (timestamptz
// resolution), unlike RFC3339Nano, which trims zeros. tick must be the
// NextRunAt read back from PostgreSQL, never a locally computed time, whose
// extra nanoseconds would give one tick two keys.
func IdempotencyKey(name string, tick time.Time) string {
	return name + "@" + tick.UTC().Format("2006-01-02T15:04:05.000000Z")
}
