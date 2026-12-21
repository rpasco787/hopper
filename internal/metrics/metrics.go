// Package metrics contains Prometheus collectors used by hopper processes.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const namespace = "hopper"

// JobBuckets spans a sub-10ms lease to a ten-minute backlog. From 10s to 180s
// adjacent buckets differ by at most 1.5x, since p99 reads near a bucket's
// upper edge; doubling buckets showed a 91s p99 as 119.4s (docs/semantics.md §14).
var JobBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 15, 20, 30, 45, 60, 90, 120, 180, 300, 600}

// RPCBuckets covers unary RPC latency, which is one or two database round trips.
var RPCBuckets = []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}

// NewRegistry returns a registry with only the Go runtime and process
// collectors. Not prometheus.DefaultRegisterer: global registration collides.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}
