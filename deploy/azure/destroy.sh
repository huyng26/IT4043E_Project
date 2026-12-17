#!/usr/bin/env bash
# DELETE the resource group and everything in it: VMs, NICs, public IPs, NSG, VNet, budget
# and all four managed disks (their data is gone for good).
#
#   destroy.sh --i-have-exported-evidence
#
# Guards, all required: the flag above (you exported the evidence, backups, models and
# reports off the cluster and verified the copies), an interactive terminal, and typing the
# resource group name. There is no --yes. Deallocating is not deleting: use stop.sh for a
# normal end of session.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

exported=0
for arg in "$@"; do
  case "${arg}" in
    --i-have-exported-evidence) exported=1 ;;
    -h | --help) sed -n '2,11p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) die "unknown option ${arg}" ;;
  esac
done
load_config
[[ "${exported}" == 1 ]] || die "refusing: pass --i-have-exported-evidence after exporting everything you need (docs/deployment.md#evidence-and-backups)"
[[ -t 0 ]] || die "refusing: the resource group name must be typed at a terminal"
az_context

az group show -n "${RESOURCE_GROUP}" --output none 2> /dev/null || die "resource group ${RESOURCE_GROUP} does not exist"

info "everything in ${RESOURCE_GROUP}"
az resource list -g "${RESOURCE_GROUP}" --query "[].{type:type, name:name}" --output table
info "managed disks that will be LOST (data included)"
az disk list -g "${RESOURCE_GROUP}" --query "[].{name:name, sizeGb:diskSizeGb, state:diskState}" --output table
echo
echo "This removes Kafka, MongoDB and HDFS data, the K3s state and any local volumes."
read -r -p "Type the resource group name (${RESOURCE_GROUP}) to delete it: " typed
[[ "${typed}" == "${RESOURCE_GROUP}" ]] || die "name did not match; nothing was deleted"

az group delete --name "${RESOURCE_GROUP}" --yes
log_cost_event note "${RESOURCE_GROUP}" "resource-group-deleted"
echo "deleted ${RESOURCE_GROUP}. Check the portal's Cost analysis for a few days for leftover resources."
