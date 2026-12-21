package store

import (
	"math"
	"math/rand/v2"
	"time"
)

// RetryPolicy computes the backoff before a failed job is retried, for both
// Nack and the lease reaper.
//
//	delay = min(Cap, Base * 2^(attempts-1)) * U(0.75, 1.25)
type RetryPolicy struct {
	Base time.Duration
	Cap  time.Duration
	rand func() float64 // returns [0,1); nil means math/rand/v2. Tests inject a fixed value.
}

// DefaultRetryPolicy is base 1s, cap 5m.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{Base: time.Second, Cap: 5 * time.Minute}
}

// Delay returns the backoff after attempts leases; the first retry waits about Base.
func (p RetryPolicy) Delay(attempts int32) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	// float64 so large exponents saturate at Cap instead of overflowing int64.
	raw := math.Min(float64(p.Cap), float64(p.Base)*math.Pow(2, float64(attempts-1)))

	u := p.rand
	if u == nil {
		u = rand.Float64
	}
	jitter := 0.75 + 0.5*u()

	return time.Duration(raw * jitter)
}
