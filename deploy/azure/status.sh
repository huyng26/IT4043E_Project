#!/usr/bin/env bash
# Read-only: power state, addresses, disks, auto-shutdown and logged running hours.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
load_config
az_context

az group show -n "${RESOURCE_GROUP}" --query name --output tsv > /dev/null 2>&1 \
  || { echo "resource group ${RESOURCE_GROUP} does not exist"; exit 0; }

info "virtual machines"
az vm list -g "${RESOURCE_GROUP}" --show-details \
  --query "[].{name:name, power:powerState, size:hardwareProfile.vmSize, privateIp:privateIps, publicIp:publicIps}" --output table
info "disks (these bill even when the VMs are deallocated)"
az disk list -g "${RESOURCE_GROUP}" \
  --query "[].{name:name, sizeGb:diskSizeGb, sku:sku.name, state:diskState, attachedTo:managedBy}" --output table
info "data disk settings"
for vm in "${VMS[@]}"; do
  az vm show -g "${RESOURCE_GROUP}" -n "${vm}" \
    --query "{vm:name, dataDisks:storageProfile.dataDisks[].{lun:lun, caching:caching, deleteOption:deleteOption}}" --output json 2> /dev/null || true
done
info "auto-shutdown schedules"
az resource list -g "${RESOURCE_GROUP}" --resource-type Microsoft.DevTestLab/schedules \
  --query "[].name" --output tsv 2> /dev/null || true
info "logged running hours (${COST_LOG})"
for vm in "${VMS[@]}"; do echo "${vm}: $(logged_hours "${vm}") h"; done
estimate_cost
