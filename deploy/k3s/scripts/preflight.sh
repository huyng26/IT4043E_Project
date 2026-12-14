#!/usr/bin/env bash
# Read-only checks before `kubectl apply -k deploy/k3s`. Prints every problem found.
set -uo pipefail
namespace=urban-air
problems=0
problem() { echo "PROBLEM: $*"; problems=$((problems + 1)); }

command -v kubectl > /dev/null || { echo "kubectl is not installed"; exit 1; }
kubectl version > /dev/null 2>&1 || { echo "cannot reach the cluster"; exit 1; }
echo "context: $(kubectl config current-context)"

ready="$(kubectl get nodes --no-headers | awk '$2 == "Ready"' | wc -l)"
[[ "${ready}" -ge 2 ]] || problem "expected 2 Ready nodes, found ${ready}"
for label in a b; do
  count="$(kubectl get nodes -l "urban-air/node=${label}" --no-headers 2> /dev/null | wc -l)"
  [[ "${count}" -eq 1 ]] || problem "expected exactly one node labeled urban-air/node=${label}, found ${count}"
done
for secret in mongo-admin mongo-app mongo-reader openaq; do
  kubectl -n "${namespace}" get secret "${secret}" > /dev/null 2>&1 || problem "secret ${secret} is missing"
done
images="$(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.images[*].names}{"\n"}{end}')"
for image in spark-k8s crawler api dashboard; do
  count="$(grep -c "urban-air-quality-${image}:local" <<< "${images}")"
  [[ "${count}" -ge 2 ]] || problem "urban-air-quality-${image}:local is on ${count} node(s), import it on both"
done
# On a later start every volume must still belong to its original claim.
kubectl get persistentvolumes --no-headers 2> /dev/null | grep '^urban-air-' | grep -E 'Released|Failed' \
  && problem "a data volume lost its claim; do not delete it, see docs/deployment.md (Operations)"
if kubectl -n "${namespace}" get configmap hdfs-bootstrap > /dev/null 2>&1; then
  echo "NOTE: hdfs-bootstrap allows formatting an empty NameNode; delete it after the first install"
fi

[[ "${problems}" -eq 0 ]] && echo "preflight passed"
exit $((problems > 0))
