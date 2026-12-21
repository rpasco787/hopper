#!/usr/bin/env bash
# Installs the CloudNativePG operator (chart 0.29.2, operator 1.30.2) in
# cnpg-system on the kind cluster "hopper", creating it if needed:
#   scripts/kind-cnpg.sh
#   scripts/kind-up.sh -f deploy/kind/replicated.yaml --timeout 10m
# Pinned, no Helm repo added; every call names kind-hopper.
# The chart pins PostgreSQL 16 (postgres.cloudnativepg.image), not the
# operator's default 18. synchronous.failoverQuorum is left off: the proofs
# crash the primary alone, and failover still promotes the most-caught-up standby.
set -euo pipefail
cd "$(dirname "$0")/.."

cluster=hopper
context=kind-hopper
version=0.29.2

if ! kind get clusters | grep -qx "$cluster"; then
  kind create cluster --config deploy/kind/cluster.yaml
fi

helm upgrade --install cnpg cloudnative-pg --repo https://cloudnative-pg.github.io/charts \
  --version "$version" --kube-context "$context" -n cnpg-system --create-namespace \
  --wait --timeout 5m
# The chart's Cluster needs the CRD, and --wait has seen the operator, which
# serves its webhook, ready.
kubectl --context "$context" get crd clusters.postgresql.cnpg.io >/dev/null

echo "CloudNativePG (chart $version) is ready on $context"
