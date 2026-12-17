#!/usr/bin/env bash
# Snapshot of the whole system for the report. Run on node A at least at the start, the
# middle and the end of every session. Read-only; every step is independent, so one failing
# command never loses the others, and each failure is recorded in INDEX.md.
#
#   deploy/k3s/scripts/collect-evidence.sh [--out DIR] [--skip-archive-verify] [--label NAME]
#
# Writes data/outputs/evidence/<date>/<time>[-label]/ (ignored by Git) with:
#   nodes-pods.txt top-nodes.txt top-pods.txt executors.txt events.txt versions.txt
#   kafka-offsets.json kafka-consumer-groups.txt lag.json
#   hdfs-report.txt hdfs-fsck.txt archive-frontier.json archive-verify.json
#   mongo-summary.json spark-history-apps.json disk.txt   and   INDEX.md (commit, times, sha256).
set -uo pipefail
# shellcheck source=cluster-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/cluster-lib.sh"

out=""
label=""
verify=1
while [[ $# -gt 0 ]]; do
  case "$1" in
    --out) out="$2"; shift 2 ;;
    --label) label="-$2"; shift 2 ;;
    --skip-archive-verify) verify=0; shift ;;
    -h | --help) sed -n '2,14p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
[[ -n "${out}" ]] || out="${REPO_ROOT}/data/outputs/evidence/$(date -u +%F)/$(date -u +%H%M%S)${label}"
mkdir -p "${out}"
started="$(date -u +%FT%TZ)"
failures=()

# capture FILE COMMAND...: stdout to FILE, a failure is noted but never stops the run.
capture() {
  local file="$1"
  shift
  if "$@" > "${out}/${file}" 2> "${out}/${file}.err"; then
    [[ -s "${out}/${file}.err" ]] || rm -f "${out}/${file}.err"
  else
    failures+=("${file}: exit $?")
  fi
}

capture nodes-pods.txt kubectl get nodes,pods -A -o wide
capture top-nodes.txt kubectl top nodes
capture top-pods.txt kubectl top pods -A --containers
capture executors.txt k get pods -l spark-role=executor -o wide
capture events.txt k get events --sort-by=.lastTimestamp
capture workloads.txt k get deployments,statefulsets,jobs,pvc,svc -o wide

{
  echo "commit: $(git -C "${REPO_ROOT}" rev-parse HEAD 2> /dev/null || echo unknown)"
  echo "git status (short):"
  git -C "${REPO_ROOT}" status --short 2> /dev/null | head -20
  echo "k3s: $(k3s --version 2> /dev/null | head -1)"
  kubectl version 2> /dev/null
  echo "images on the nodes:"
  kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{": "}{.status.nodeInfo.containerRuntimeVersion}{"\n"}{end}'
  echo "configuration hashes:"
  k get configmap app-config spark-config spark-local-config -o json 2> /dev/null | sha256sum
} > "${out}/versions.txt" 2>&1

# Kafka: log end offsets, groups (Spark does not commit to groups: see lag.json for the real lag).
capture kafka-offsets.txt kafka_end_offsets
python3 "${SCRIPT_DIR}/offset_lag.py" kafka-end "${out}/kafka-offsets.txt" > "${out}/kafka-offsets.json" 2> /dev/null || failures+=("kafka-offsets.json")
capture kafka-consumer-groups.txt k exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --all-groups --describe

# Real lag from the checkpoint and the archive manifest chain.
checkpoint="$(speed_checkpoint_path)"
{
  echo "{"
  echo "\"archive\":"
  if archive_latest_manifest live live > "${out}/archive-latest-manifest.json" 2> /dev/null; then
    python3 "${SCRIPT_DIR}/offset_lag.py" manifest "${out}/archive-latest-manifest.json" > "${out}/archive-position.json" &&
      python3 "${SCRIPT_DIR}/offset_lag.py" lag "${out}/kafka-offsets.json" "${out}/archive-position.json" || echo null
  else
    echo null
  fi
  echo ",\"speed\":"
  if [[ -n "${checkpoint}" ]] && speed_latest_offsets "${checkpoint}" > "${out}/speed-latest-offsets.txt" 2> /dev/null; then
    python3 "${SCRIPT_DIR}/offset_lag.py" checkpoint "${out}/speed-latest-offsets.txt" > "${out}/speed-position.json" &&
      python3 "${SCRIPT_DIR}/offset_lag.py" lag "${out}/kafka-offsets.json" "${out}/speed-position.json" || echo null
  else
    echo null
  fi
  echo "}"
} > "${out}/lag.json" 2> /dev/null

# HDFS and the raw archive.
capture hdfs-report.txt k exec hdfs-namenode-0 -- hdfs dfsadmin -report
capture hdfs-fsck.txt k exec hdfs-namenode-0 -- sh -c 'hdfs fsck /urban-air | tail -25'
if [[ "${verify}" == 1 ]]; then
  # shellcheck disable=SC2016
  capture archive-verify.json k exec deployment/archiver -- sh -c 'python -m streaming.archive verify --root "$ARCHIVE_ROOT" --dataset live'
fi

# MongoDB and the Spark History Server (through the API server's service proxy; no exec needed).
capture mongo-summary.json mongo_summary
capture spark-history-apps.json kubectl get --raw "/api/v1/namespaces/${NS}/services/spark-history:18080/proxy/api/v1/applications?limit=50"

{
  echo "data disk as seen from the pods (percent used):"
  echo "node a (hdfs-datanode-0 /data): $(data_disk_percent hdfs-datanode-0 /data)"
  echo "node b (hdfs-datanode-1 /data): $(data_disk_percent hdfs-datanode-1 /data)"
  echo "this machine:"
  df -h /data 2> /dev/null
  echo "HDFS capacity:"
  k exec hdfs-namenode-0 -- hdfs dfsadmin -report 2> /dev/null | grep -E '^(Configured Capacity|DFS Used|DFS Used%|DFS Remaining|Under replicated|Missing)' | head -8
} > "${out}/disk.txt" 2>&1

# Index with hashes, so every artifact can be cited and checked later.
{
  echo "# Evidence snapshot"
  echo
  echo "- started: ${started}"
  echo "- finished: $(date -u +%FT%TZ)"
  echo "- host: $(hostname)"
  echo "- commit: $(git -C "${REPO_ROOT}" rev-parse HEAD 2> /dev/null || echo unknown)"
  echo "- command: collect-evidence.sh $*"
  echo
  if [[ ${#failures[@]} -gt 0 ]]; then
    echo "## Steps that failed (the matching .err file has the message)"
    printf -- '- %s\n' "${failures[@]}"
    echo
  fi
  echo "## Files (sha256)"
  (cd "${out}" && find . -type f ! -name INDEX.md -printf '%P\n' | sort | xargs sha256sum | sed 's/^/    /')
} > "${out}/INDEX.md"

echo "evidence written to ${out}"
[[ ${#failures[@]} -eq 0 ]] || { echo "failed steps: ${failures[*]}" >&2; exit 1; }
