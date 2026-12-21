package metrics

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestJobBucketsResolveABacklog checks adjacent buckets in 10s-180s differ by
// at most 1.5x, which bounds how far histogram_quantile's p99 can overstate.
func TestJobBucketsResolveABacklog(t *testing.T) {
	require.IsIncreasing(t, JobBuckets)
	require.Equal(t, 600.0, JobBuckets[len(JobBuckets)-1], "a ten-minute backlog must not clamp")
	for i := 1; i < len(JobBuckets); i++ {
		lo, hi := JobBuckets[i-1], JobBuckets[i]
		if lo < 10 || hi > 180 {
			continue
		}
		require.LessOrEqual(t, hi/lo, 1.5, "buckets %g and %g are too far apart", lo, hi)
	}
}
