// Package debughttp serves Go's runtime profiles for -debug-listen on
// cmd/broker and cmd/worker (docs/semantics.md §14).
package debughttp

import (
	"net/http"
	"net/http/pprof"
	"time"
)

// NewServer serves the runtime profiles on a private mux, not
// http.DefaultServeMux. /debug/pprof/cmdline is deliberately absent: -dsn
// carries the database password. No write timeout: pprof refuses profile
// durations longer than it.
func NewServer() *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/pprof/", pprof.Index) // index, heap, goroutine, allocs, block, mutex
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("POST /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
}
