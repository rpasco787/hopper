package worker

import (
	"math/rand/v2"
	"time"
)

// Reconnect and confirmation retry pacing. Job retry scheduling belongs to the
// store (docs/semantics.md §6).
const (
	backoffBase = 100 * time.Millisecond
	// backoffCap caps the delay before jitter; the longest wait is 6.25s.
	backoffCap = 5 * time.Second

	jitterFloor = 0.75
	jitterRange = 0.5 // so the multiplier lands in [0.75, 1.25).
)

// backoff produces exponentially growing, jittered delays. Not safe for
// concurrent use. Jitter keeps workers from reconnecting in lockstep after a
// broker restart.
type backoff struct {
	attempt int
	// jitter returns a value in [0, 1); a field so tests can pin it.
	jitter func() float64
}

func newBackoff() *backoff {
	return &backoff{jitter: rand.Float64}
}

// next returns the next delay and advances the sequence.
func (b *backoff) next() time.Duration {
	// Bound the shift: an overflowed Duration is negative and fires at once.
	d := backoffCap
	if b.attempt < 62 {
		if shifted := backoffBase << b.attempt; shifted > 0 && shifted < backoffCap {
			d = shifted
		}
	}
	b.attempt++
	return time.Duration(float64(d) * (jitterFloor + jitterRange*b.jitter()))
}

// reset restarts the sequence. Call it only after an attempt did real work:
// resetting on an immediate clean EOF makes a tight loop.
func (b *backoff) reset() { b.attempt = 0 }
