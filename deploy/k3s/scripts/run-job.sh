#!/usr/bin/env bash
# Run one on-demand job directory (a kustomization with Job objects), wait, print its logs.
#
#   deploy/k3s/scripts/run-job.sh JOBS_DIR [--pause-speed] [--timeout 60m] [--no-wait] [--no-logs]
#
# JOBS_DIR is a path or a name under deploy/k3s/jobs (for example `batch`, `ml`, `bench`).
# It deletes the previous Jobs of that name (Job specs are immutable), applies the
# kustomization, waits until every Job completes or fails, and prints the logs. With
# --pause-speed the speed job is scaled to 0 first, so two Spark applications never compete
# for the executor slots, and it is ALWAYS scaled back afterwards, even on failure or Ctrl-C.
# Edit the directory's kustomization.yaml parameters (GENERATION, RUN_ID, ...) before running.
# Exit code: 0 all Jobs succeeded, 1 a Job failed or timed out.
set -uo pipefail
NS="${NAMESPACE:-urban-air}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
jobs_root="$(cd "${here}/../jobs" && pwd)"

die() { echo "ERROR: $*" >&2; exit 2; }

target=""
pause=0
wait_for=1
logs=1
timeout_minutes=60
while [[ $# -gt 0 ]]; do
  case "$1" in
    --pause-speed) pause=1; shift ;;
    --no-wait) wait_for=0; shift ;;
    --no-logs) logs=0; shift ;;
    --timeout) timeout_minutes="${2%m}"; shift 2 ;;
    -h | --help) sed -n '2,13p' "${BASH_SOURCE[0]}"; exit 0 ;;
    -*) die "unknown option $1" ;;
    *) [[ -z "${target}" ]] || die "one jobs directory at a time"; target="$1"; shift ;;
  esac
done
[[ -n "${target}" ]] || die "usage: run-job.sh JOBS_DIR [--pause-speed] [--timeout 60m]"
# The repository root also has ml/ and bench/ code folders: a path counts only if it is a kustomization.
if [[ -f "${target}/kustomization.yaml" ]]; then dir="$(cd "${target}" && pwd)"; elif [[ -d "${jobs_root}/${target}" ]]; then dir="${jobs_root}/${target}"; else die "no such jobs directory: ${target}"; fi
[[ -f "${dir}/kustomization.yaml" ]] || die "${dir}/kustomization.yaml not found"
command -v kubectl > /dev/null || die "kubectl not found"

# Job names, from the rendered kustomization (kubectl sorts keys: metadata.name follows labels).
rendered="$(kubectl kustomize "${dir}")" || die "kustomize failed for ${dir}"
mapfile -t job_names < <(awk '/^kind: Job$/ {job = 1; next} job && /^  name: / {print $2; job = 0}' <<< "${rendered}")
[[ ${#job_names[@]} -gt 0 ]] || die "${dir} defines no Job"
echo "jobs: ${job_names[*]}"

speed_replicas=""
resume_speed() {
  if [[ -n "${speed_replicas}" ]]; then
    echo "==> scaling spark-speed back to ${speed_replicas}"
    kubectl -n "${NS}" scale deployment/spark-speed --replicas="${speed_replicas}"
  fi
}
trap resume_speed EXIT
if [[ "${pause}" == 1 ]]; then
  speed_replicas="$(kubectl -n "${NS}" get deployment spark-speed -o jsonpath='{.spec.replicas}')"
  [[ -n "${speed_replicas}" && "${speed_replicas}" != 0 ]] || speed_replicas=""
  echo "==> pausing spark-speed (was ${speed_replicas:-already 0})"
  kubectl -n "${NS}" scale deployment/spark-speed --replicas=0
  kubectl -n "${NS}" wait --for=delete pod -l app.kubernetes.io/name=spark-speed --timeout=180s
  kubectl -n "${NS}" wait --for=delete pod -l spark-role=executor --timeout=180s
fi

echo "==> deleting previous Jobs"
for name in "${job_names[@]}"; do kubectl -n "${NS}" delete job "${name}" --ignore-not-found --wait=true; done
echo "==> applying ${dir}"
kubectl apply -k "${dir}" || die "apply failed"
[[ "${wait_for}" == 1 ]] || { echo "not waiting (--no-wait)"; exit 0; }

status=0
deadline=$((SECONDS + timeout_minutes * 60))
for name in "${job_names[@]}"; do
  while true; do
    succeeded="$(kubectl -n "${NS}" get job "${name}" -o jsonpath='{.status.succeeded}' 2> /dev/null)"
    failed="$(kubectl -n "${NS}" get job "${name}" -o jsonpath='{.status.failed}' 2> /dev/null)"
    if [[ "${succeeded:-0}" -ge 1 ]]; then echo "job/${name}: complete"; break; fi
    if [[ "${failed:-0}" -ge 1 ]]; then echo "job/${name}: FAILED"; status=1; break; fi
    if [[ "${SECONDS}" -ge "${deadline}" ]]; then echo "job/${name}: timed out after ${timeout_minutes} minutes (still running; not deleted)"; status=1; break; fi
    sleep 10
  done
  if [[ "${logs}" == 1 ]]; then
    echo "==> logs of job/${name}"
    kubectl -n "${NS}" logs "job/${name}" --all-containers --prefix --tail=300 2>&1 || true
  fi
done
exit "${status}"
