// Package chaos breaks a running Compose stack on purpose and checks, against
// the database and every worker's log, that no job was lost and no handler ran
// more often than attempt accounting allows (docs/semantics.md §11, §15).
// Behind the chaos build tag; with Docker running:
//
//	go test -tags chaos -count=1 -timeout 60m -v ./test/chaos
//
// Each test brings up its own stack as Compose project hopper-chaos and
// removes it afterwards, so run one `go test` at a time.
//
// Environment: HOPPER_CHAOS_DIR keeps each test's evidence; HOPPER_CHAOS_JOBS,
// HOPPER_CHAOS_JOB_MS, HOPPER_CHAOS_SEED and HOPPER_CHAOS_LONG_OUTAGE tune the
// worker-kill and outage runs. HOPPER_CHAOS_SHARDS=2 runs over two PostgreSQL
// shards (shards.yaml); "PostgreSQL" outages then stop shard 0 only.
// HOPPER_CONFORMANCE_WORKER runs a named worker image (worker-image.yaml); the
// conformance build tag selects the conformance scenarios.
package chaos
