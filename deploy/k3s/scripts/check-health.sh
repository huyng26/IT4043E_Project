#!/usr/bin/env bash
# Session health check: exits non-zero when something needs attention. Run it at the start,
# every 30-60 minutes and before stopping (docs/deployment.md#session-checklist). Read-only.
#
#   deploy/k3s/scripts/check-health.sh [--quiet]
#
# Problems (exit 1):  a pod that should run is not ready or is crash-looping; the raw
# archiver is more than ARCHIVE_LAG_MAX records behind Kafka; a data disk is above
# DISK_MAX_PCT; the speed job or the archiver lag GREW since the previous run (state kept in
# STATE_FILE; run it twice a few minutes apart); more than DIRTY_MAX keys wait for recomputation.
# Warnings (exit 0): speed job lag above SPEED_LAG_MAX, speed_batches older than SPEED_STALE_MIN
# minutes, pods that restarted.
# Needs python3 and kubectl (node A has both). Thresholds are environment variables:
ARCHIVE_LAG_MAX="${ARCHIVE_LAG_MAX:-50000}"
SPEED_LAG_MAX="${SPEED_LAG_MAX:-50000}"
LAG_GROWTH_MIN="${LAG_GROWTH_MIN:-1000}"
DISK_MAX_PCT="${DISK_MAX_PCT:-75}"
DIRTY_MAX="${DIRTY_MAX:-1000}"
SPEED_STALE_MIN="${SPEED_STALE_MIN:-15}"
STATE_FILE="${STATE_FILE:-/tmp/urban-air-health-state.json}"
set -uo pipefail
# shellcheck source=cluster-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/cluster-lib.sh"

quiet=0
[[ "${1:-}" == "--quiet" ]] && quiet=1
problems=0
problem() { echo "PROBLEM: $*"; problems=$((problems + 1)); }
warn() { echo "WARNING: $*"; }
ok() { [[ "${quiet}" == 1 ]] || echo "ok: $*"; }

kubectl version > /dev/null 2>&1 || { echo "PROBLEM: kubectl cannot reach the cluster"; exit 1; }
workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT

# --- pods ---------------------------------------------------------------------------------
not_ready="$(k get pods --no-headers 2> /dev/null | awk '
  $3 == "Completed" { next }
  { split($2, ready, "/") }
  $3 != "Running" || ready[1] != ready[2] { print $1 " (" $3 ", ready " $2 ")" }')"
if [[ -n "${not_ready}" ]]; then
  while IFS= read -r line; do problem "pod not ready: ${line}"; done <<< "${not_ready}"
else
  ok "all pods ready ($(k get pods --no-headers 2> /dev/null | awk '$3 == "Running"' | wc -l) running)"
fi
restarts="$(k get pods --no-headers 2> /dev/null | awk '$4 + 0 >= 3 { print $1 " restarted " $4 " times" }')"
[[ -z "${restarts}" ]] || while IFS= read -r line; do warn "${line}"; done <<< "${restarts}"

# --- disks --------------------------------------------------------------------------------
for entry in "a:hdfs-datanode-0" "b:hdfs-datanode-1"; do
  node="${entry%%:*}"
  pod="${entry##*:}"
  used="$(data_disk_percent "${pod}" /data)"
  if [[ -z "${used}" ]]; then
    problem "cannot read the disk usage of node ${node} (${pod} not running?)"
  elif [[ "${used}" -gt "${DISK_MAX_PCT}" ]]; then
    problem "data disk of node ${node} is ${used}% used (limit ${DISK_MAX_PCT}%)"
  else
    ok "data disk of node ${node}: ${used}% used"
  fi
done

# --- lag ----------------------------------------------------------------------------------
lag_total() {  # file holding lag JSON -> total or empty
  python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["total_lag"])' "$1" 2> /dev/null
}
previous() {  # name -> previous total or empty
  [[ -f "${STATE_FILE}" ]] || return 0
  python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get(sys.argv[2], ""))' "${STATE_FILE}" "$1" 2> /dev/null
}
if kafka_end_offsets > "${workdir}/end.txt" 2> /dev/null && [[ -s "${workdir}/end.txt" ]]; then
  python3 "${SCRIPT_DIR}/offset_lag.py" kafka-end "${workdir}/end.txt" > "${workdir}/end.json"
  declare -A current=()
  if archive_latest_manifest live live > "${workdir}/manifest.json" 2> /dev/null; then
    python3 "${SCRIPT_DIR}/offset_lag.py" manifest "${workdir}/manifest.json" > "${workdir}/archive-pos.json"
    python3 "${SCRIPT_DIR}/offset_lag.py" lag "${workdir}/end.json" "${workdir}/archive-pos.json" > "${workdir}/archive-lag.json"
    current[archive]="$(lag_total "${workdir}/archive-lag.json")"
  else
    warn "no archive manifest yet (archiver has not committed anything)"
  fi
  checkpoint="$(speed_checkpoint_path)"
  if [[ -n "${checkpoint}" ]] && speed_latest_offsets "${checkpoint}" > "${workdir}/speed.txt" 2> /dev/null; then
    python3 "${SCRIPT_DIR}/offset_lag.py" checkpoint "${workdir}/speed.txt" > "${workdir}/speed-pos.json"
    python3 "${SCRIPT_DIR}/offset_lag.py" lag "${workdir}/end.json" "${workdir}/speed-pos.json" > "${workdir}/speed-lag.json"
    current[speed]="$(lag_total "${workdir}/speed-lag.json")"
  else
    warn "speed job has no completed micro-batch in its checkpoint yet"
  fi
  declare -A limits=()
  limits[archive]="${ARCHIVE_LAG_MAX}"
  limits[speed]="${SPEED_LAG_MAX}"
  for name in archive speed; do
    now="${current[${name}]:-}"
    [[ -n "${now}" ]] || continue
    before="$(previous "${name}")"
    if [[ "${now}" -gt "${limits[${name}]}" ]]; then
      if [[ "${name}" == archive ]]; then problem "archive lag ${now} records (limit ${limits[${name}]})"; else warn "speed lag ${now} records (limit ${limits[${name}]})"; fi
    else
      ok "${name} lag ${now} records"
    fi
    if [[ -n "${before}" && "${now}" -gt "${before}" && "${now}" -gt "${LAG_GROWTH_MIN}" ]]; then
      problem "${name} lag is growing: ${before} -> ${now} since the previous check"
    fi
  done
  python3 - "${STATE_FILE}" "${current[archive]:-}" "${current[speed]:-}" <<'PY'
import json, sys
path, archive, speed = sys.argv[1:4]
state = {}
if archive:
    state["archive"] = int(archive)
if speed:
    state["speed"] = int(speed)
json.dump(state, open(path, "w"))
PY
else
  problem "cannot read Kafka offsets (is kafka-0 ready?)"
fi

# --- MongoDB: dirty keys and speed batches -------------------------------------------------
if mongo_summary > "${workdir}/mongo.json" 2> /dev/null && [[ -s "${workdir}/mongo.json" ]]; then
  dirty="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["dirty_keys"])' "${workdir}/mongo.json" 2> /dev/null)"
  if [[ -z "${dirty}" ]]; then
    warn "could not read the dirty-key count"
  elif [[ "${dirty}" -gt "${DIRTY_MAX}" ]]; then
    problem "${dirty} dirty keys wait for recomputation (limit ${DIRTY_MAX})"
  else
    ok "${dirty} dirty keys"
  fi
  stale="$(python3 - "${workdir}/mongo.json" "${SPEED_STALE_MIN}" <<'PY' 2> /dev/null
import json, sys
from datetime import datetime, timezone
doc = json.load(open(sys.argv[1]))
stamp = doc.get("speed_batches_latest_id_time")
if not doc.get("speed_batches_present"):
    print("absent")
elif stamp:
    when = datetime.fromisoformat(stamp["$date"].replace("Z", "+00:00")) if isinstance(stamp, dict) else datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    age = (datetime.now(timezone.utc) - when).total_seconds() / 60
    print(f"stale {age:.0f}" if age > float(sys.argv[2]) else f"fresh {age:.0f}")
PY
)"
  speed_replicas="$(k get deployment spark-speed -o jsonpath='{.spec.replicas}' 2> /dev/null)"
  case "${stale}" in
    stale*) [[ "${speed_replicas:-0}" -gt 0 ]] && warn "newest speed_batches document is ${stale#stale } minutes old (limit ${SPEED_STALE_MIN}); idle input also looks like this" ;;
    fresh*) ok "newest speed_batches document is ${stale#fresh } minutes old" ;;
  esac
else
  problem "cannot read MongoDB (is mongodb-0 ready?)"
fi

if [[ "${problems}" -eq 0 ]]; then echo "HEALTHY"; else echo "UNHEALTHY: ${problems} problem(s)"; fi
exit $((problems > 0))
