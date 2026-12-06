#!/usr/bin/env bash
# Verify on a dedicated kind cluster with the lab image already loaded.
set -euo pipefail
: "${KUBECONFIG:?set this to the dedicated lab cluster kubeconfig}"
[ "$(kubectl config current-context)" = kind-resume-gap-inference ] || {
  echo "Use the dedicated kind-resume-gap-inference context" >&2
  exit 1
}

ROOT="$(cd "$(dirname "$0")" && pwd)"
REPORTS="${1:?usage: verify_kubernetes.sh <report directory>}"
mkdir -p "$REPORTS"
NAMESPACE="model-release-$(date +%s)-$$"
kubectl create namespace "$NAMESPACE"
trap 'kubectl delete namespace "$NAMESPACE" --wait=false >/dev/null' EXIT
k() { kubectl -n "$NAMESPACE" "$@"; }
rollout() { k rollout status deployment/model-release --timeout=90s; }

probe() {
  local pod
  # Pin the client to the known ready replica, while scoring over the Service.
  # The failed revision may already be first in deployment selector order.
  pod="$(k get pods -l app=model-release -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.containerStatuses[0].ready}{" "}{.metadata.deletionTimestamp}{"\n"}{end}' |
    awk '$2 == "true" && NF == 2 { print $1; exit }')"
  test -n "$pod"
  k exec "$pod" -- python /app/probe.py http://model-release:8000 "$1" |
    tee "$REPORTS/$2.json"
}

k apply -f "$ROOT/deployment.yaml"
rollout
probe knn baseline

k set env deployment/model-release MODEL_VERSION=svc
rollout
probe svc candidate

k set env deployment/model-release MODEL_VERSION=broken
if k rollout status deployment/model-release --timeout=15s; then
  echo "Broken release reached readiness" >&2
  exit 1
fi
broken_pod="$(k get pods -l app=model-release -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.containers[0].env[0].value}{"\n"}{end}' |
  awk '$2 == "broken" { print $1; exit }')"
test -n "$broken_pod"
k logs "$broken_pod" >"$REPORTS/broken-startup.log"
grep -q 'Unknown model version: broken' "$REPORTS/broken-startup.log"
probe svc held
k rollout undo deployment/model-release --to-revision=1
rollout
probe knn rolled-back

python3 - "$REPORTS" <<'PY'
import json
import sys
from pathlib import Path
root = Path(sys.argv[1])
base, candidate, held, rollback = [
    json.loads((root / f"{name}.json").read_text())
    for name in ("baseline", "candidate", "held", "rolled-back")
]
assert all(result["cases"] == 450 and result["request_errors"] == 0
           for result in (base, candidate, held, rollback))
assert candidate["accuracy"] >= base["accuracy"] - 0.01
assert candidate["output_sha256"] == held["output_sha256"]
assert base["output_sha256"] == rollback["output_sha256"]
print("PASS: candidate held through failed rollout, then baseline outputs restored.")
PY
