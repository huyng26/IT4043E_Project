#!/usr/bin/env bash
# Run on node A after EVERY VM start (and after bootstrap). Read-only: it checks, it does
# not repair. Exit code 0 means the platform is ready for `kubectl apply -k deploy/k3s`.
#
#   deploy/vm/post-boot-check.sh [--peer-ip 10.0.0.5] [--no-peer] [--skip-preflight]
set -uo pipefail

peer_ip=10.0.0.5
peer=1
preflight=1
while [[ $# -gt 0 ]]; do
  case "$1" in
    --peer-ip) peer_ip="$2"; shift 2 ;;
    --no-peer) peer=0; shift ;;
    --skip-preflight) preflight=0; shift ;;
    -h | --help) sed -n '2,6p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
problems=0
problem() { echo "PROBLEM: $*"; problems=$((problems + 1)); }
ok() { echo "ok: $*"; }

check_data() {  # label, command prefix...
  local label="$1"
  shift
  if "$@" findmnt -n /data > /dev/null 2>&1; then
    ok "${label}: /data is mounted from $("$@" findmnt -n -o SOURCE /data)"
  else
    problem "${label}: /data is NOT mounted (a pod would silently use the OS disk). Run: sudo mount /data; check 'lsblk' and /etc/fstab"
    return
  fi
  if "$@" test -d /data/urban-air && [[ -n "$("$@" ls -A /data/urban-air 2> /dev/null)" ]]; then
    ok "${label}: /data/urban-air has $("$@" ls /data/urban-air | tr '\n' ' ')"
  else
    problem "${label}: /data/urban-air is missing or empty: this looks like a first install, or the wrong disk is mounted"
  fi
  local used
  used="$("$@" df --output=pcent /data | tail -1 | tr -dc '0-9')"
  [[ "${used}" -lt 75 ]] && ok "${label}: /data ${used}% used" || problem "${label}: /data is ${used}% used (limit 75%)"
}

check_data "node a" env
if [[ "${peer}" == 1 ]]; then
  check_data "node b" ssh -i "${HOME}/.ssh/node_link" -o IdentitiesOnly=yes -o ConnectTimeout=10 -o BatchMode=yes "$(id -un)@${peer_ip}"
fi

if systemctl is-active --quiet k3s; then ok "k3s server service is active"; else problem "k3s service is not active (sudo journalctl -u k3s -n 50)"; fi

if ! command -v kubectl > /dev/null || ! kubectl version > /dev/null 2>&1; then
  problem "kubectl cannot reach the API server (is ~/.kube/config present?)"
else
  ready="$(kubectl get nodes --no-headers 2> /dev/null | awk '$2 == "Ready"' | wc -l)"
  [[ "${ready}" -ge 2 ]] && ok "${ready} nodes Ready" || problem "expected 2 Ready nodes, found ${ready}: $(kubectl get nodes --no-headers 2>&1 | tr '\n' ';')"
  for label in a b; do
    count="$(kubectl get nodes -l "urban-air/node=${label}" --no-headers 2> /dev/null | wc -l)"
    [[ "${count}" -eq 1 ]] && ok "node label urban-air/node=${label}" \
      || problem "node label urban-air/node=${label} found ${count}x; fix: kubectl label node <name> urban-air/node=${label} --overwrite"
  done
  kubectl top nodes 2> /dev/null || echo "note: metrics-server not ready yet (give it a minute)"
  if [[ "${preflight}" == 1 ]]; then
    echo "--- deploy/k3s/scripts/preflight.sh"
    "${root}/deploy/k3s/scripts/preflight.sh" || problem "cluster preflight reported problems (expected before the first install: secrets and images)"
  fi
fi

if [[ "${problems}" -eq 0 ]]; then echo "post-boot check passed"; else echo "post-boot check: ${problems} problem(s)"; fi
exit $((problems > 0))
