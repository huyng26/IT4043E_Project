#!/usr/bin/env bash
# Deallocate both VMs and VERIFY it. A guest shutdown or `az vm stop` keeps billing compute;
# only PowerState/deallocated stops it. Records the time in the local cost log.
#
#   stop.sh [--yes]
#
# Do the cluster shutdown first (docs/deployment.md#stop-a-session-and-deallocate):
# scale workloads down, back up the NameNode image and MongoDB, export evidence.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export ASSUME_YES=0
for arg in "$@"; do
  case "${arg}" in
    --yes) export ASSUME_YES=1 ;;
    -h | --help) sed -n '2,8p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) die "unknown option ${arg}" ;;
  esac
done
load_config
az_context

echo "Have you scaled the cluster down and saved the backups and evidence? (see the stop checklist)"
confirm "Deallocate ${VM_A} and ${VM_B} now?" || die "cancelled"

for vm in "${VMS[@]}"; do
  state="$(power_state "${vm}")"
  if [[ "${state}" == "missing" ]]; then
    echo "${vm}: does not exist, skipping"
  elif [[ "${state}" == "PowerState/deallocated" ]]; then
    echo "${vm}: already deallocated"
  else
    info "deallocating ${vm} (was ${state})"
    az vm deallocate -g "${RESOURCE_GROUP}" -n "${vm}" --no-wait
  fi
done

failed=0
for vm in "${VMS[@]}"; do
  [[ "$(power_state "${vm}")" == "missing" ]] && continue
  for _ in $(seq 60); do  # up to 10 minutes
    state="$(power_state "${vm}")"
    [[ "${state}" == "PowerState/deallocated" ]] && break
    sleep 10
  done
  if [[ "${state}" == "PowerState/deallocated" ]]; then
    echo "VERIFIED ${vm}: ${state}"
    log_cost_event stop "${vm}" "deallocated"
  else
    echo "NOT DEALLOCATED ${vm}: ${state}" >&2
    log_cost_event note "${vm}" "stop-failed:${state}"
    failed=1
  fi
done
if [[ "${failed}" == 1 ]]; then
  echo "At least one VM is still billing compute. Retry stop.sh or deallocate it in the portal." >&2
  exit 1
fi
echo "Logged running hours so far: ${VM_A}=$(logged_hours "${VM_A}") ${VM_B}=$(logged_hours "${VM_B}") (cost log: ${COST_LOG})"
echo "Retained and still billing: 4 managed disks and 2 static public IPs."
