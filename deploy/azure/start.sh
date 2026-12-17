#!/usr/bin/env bash
# Start both VMs (node A first: it runs the K3s server) and log the time.
# After the VMs are up run deploy/vm/post-boot-check.sh on node A.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
load_config
az_context

for vm in "${VM_A}" "${VM_B}"; do
  state="$(power_state "${vm}")"
  if [[ "${state}" == "PowerState/running" ]]; then
    echo "${vm}: already running"
    continue
  fi
  info "starting ${vm} (was ${state})"
  az vm start -g "${RESOURCE_GROUP}" -n "${vm}" --output none
  log_cost_event start "${vm}"
done
info "state"
for vm in "${VMS[@]}"; do echo "${vm}: $(power_state "${vm}")"; done
echo "node a: $(public_ip_of a)    node b: $(public_ip_of b)"
echo "Billing is running. Remember deploy/azure/stop.sh (auto-shutdown is only a safety net at ${AUTO_SHUTDOWN_TIME} UTC)."
echo "Next: deploy/azure/ssh.sh a, then deploy/vm/post-boot-check.sh"
