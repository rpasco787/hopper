// Package k8s holds end-to-end proofs against a kind cluster running the
// hopper chart, behind the k8s build tag. Run one proof at a time, each on its
// own release:
//
//	# Rollout: a fixed worker count (--force-conflicts takes it back from the HPA).
//	scripts/kind-up.sh --set worker.replicas=3 --force-conflicts
//	go test -tags k8s -count=1 -timeout 20m -v -run TestRolloutRestartDuplicatesNothing ./test/k8s
//
//	# Autoscaling: KEDA and the monitors.
//	scripts/kind-addons.sh
//	scripts/kind-up.sh -f deploy/kind/autoscaling.yaml
//	go test -tags k8s -count=1 -timeout 30m -v -run TestAutoscalingRedeliversNothing ./test/k8s
//	go test -tags k8s -count=1 -timeout 15m -v -run TestUnknownDepthHoldsTheFallback ./test/k8s
//
//	# Failover: the operator and the replicated database. HOPPER_PROOF_DIR must be absolute.
//	scripts/kind-cnpg.sh
//	scripts/kind-up.sh -f deploy/kind/replicated.yaml --timeout 10m
//	go test -tags k8s -count=5 -timeout 90m -v -run TestPrimaryFailoverLosesNothing ./test/k8s
//	scripts/kind-up.sh -f deploy/kind/replicated.yaml -f deploy/kind/asynchronous.yaml --timeout 10m
//	go test -tags k8s -count=3 -timeout 60m -v -run TestAsynchronousFailoverCountsWhatItLoses ./test/k8s
//
//	# Soak: two shards; with postgres.mode=cloudnativepg it also fails one over.
//	scripts/kind-up.sh -f deploy/kind/shards.yaml
//	HOPPER_SOAK_DURATION=15m HOPPER_SOAK_CHUNK=100000 HOPPER_SOAK_BROKER_RESTART_EVERY=5m \
//	HOPPER_PROOF_DIR=$PWD/docs/sharding/soak-kind \
//	  go test -tags k8s -count=1 -timeout 60m -v -run TestSoak ./test/k8s
//
// Settings (defaults in the code): HOPPER_K8S_CONTEXT, _NAMESPACE, _RELEASE
// and _NODE pick the cluster. HOPPER_PROOF_WORKERS must equal the release's
// worker replicas for the rollout proof. HOPPER_PROOF_*, HOPPER_SCALE_* and
// HOPPER_FAILOVER_* size each proof's load; HOPPER_FAILOVER_LAG pauses
// replication before the crash. HOPPER_SOAK_* set the soak's rate, duration,
// faults (0 turns one off), kill method and Prometheus address. The soak
// refuses to start if a node would rotate worker logs mid-run
// (HOPPER_SOAK_LOG_CHECK=off overrides). HOPPER_PROOF_DIR keeps the evidence.
package k8s
