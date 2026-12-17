#!/usr/bin/env bash
# Create the whole environment in one resource group: network, NSG, public IPs, NICs with
# static private IPs, two VMs with a data disk each, daily auto-shutdown, and a budget.
#
#   create.sh [--yes] [--dry-run]
#
# Idempotent where practical: every resource is checked first, so a rerun after a failure
# continues instead of duplicating. --dry-run prints each `az` command without running it
# (it still performs read-only lookups). Run preflight.sh first.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

export ASSUME_YES=0
DRY_RUN=0
for arg in "$@"; do
  case "${arg}" in
    --yes) export ASSUME_YES=1 ;;
    --dry-run) DRY_RUN=1 ;;
    -h | --help) sed -n '2,10p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) die "unknown option ${arg}" ;;
  esac
done

load_config
validate_config
az_context

# Mutating commands go through run so --dry-run can show them.
run() {
  if [[ "${DRY_RUN}" == 1 ]]; then echo "DRY-RUN: $*"; else "$@"; fi
}
exists() { az "$@" --output none 2> /dev/null; }

info "plan"
cat <<PLAN
resource group   ${RESOURCE_GROUP} (${AZ_LOCATION})
network          ${VNET} ${VNET_CIDR}, subnet ${SUBNET_CIDR}, NSG ${NSG}
SSH allowed from ${OPERATOR_CIDR} only; all intra-VNet traffic allowed; everything else denied
nodes            ${VM_A} ${NODE_A_IP} (K3s server) and ${VM_B} ${NODE_B_IP} (K3s agent)
each node        ${VM_SIZE}, Ubuntu 24.04 Gen2, ${OS_DISK_GB} GiB OS disk + ${DATA_DISK_GB} GiB data disk (${DISK_SKU}, LUN 0, caching None, kept on VM delete)
public IPs       2 x Standard static IPv4
auto-shutdown    daily ${AUTO_SHUTDOWN_TIME} UTC (deallocates)
budget           ${BUDGET_USD} USD with alerts at ${BUDGET_ALERTS_USD} USD
estimate         $(estimate_cost)
PLAN
echo "The VMs start running (and billing) as soon as they are created."
confirm "Create these resources?" || die "cancelled"

info "resource group"
run az group create --name "${RESOURCE_GROUP}" --location "${AZ_LOCATION}" \
  --tags project=urban-air --output none

info "network"
run az network vnet create -g "${RESOURCE_GROUP}" -n "${VNET}" --location "${AZ_LOCATION}" \
  --address-prefixes "${VNET_CIDR}" --subnet-name "${SUBNET}" --subnet-prefixes "${SUBNET_CIDR}" --output none
run az network nsg create -g "${RESOURCE_GROUP}" -n "${NSG}" --location "${AZ_LOCATION}" --output none
run az network nsg rule create -g "${RESOURCE_GROUP}" --nsg-name "${NSG}" -n allow-ssh-operator \
  --priority 100 --direction Inbound --access Allow --protocol Tcp \
  --source-address-prefixes "${OPERATOR_CIDR}" --source-port-ranges '*' \
  --destination-address-prefixes '*' --destination-port-ranges 22 --output none
run az network nsg rule create -g "${RESOURCE_GROUP}" --nsg-name "${NSG}" -n allow-vnet-all \
  --priority 110 --direction Inbound --access Allow --protocol '*' \
  --source-address-prefixes VirtualNetwork --source-port-ranges '*' \
  --destination-address-prefixes VirtualNetwork --destination-port-ranges '*' --output none
run az network nsg rule create -g "${RESOURCE_GROUP}" --nsg-name "${NSG}" -n deny-all-other-inbound \
  --priority 4000 --direction Inbound --access Deny --protocol '*' \
  --source-address-prefixes '*' --source-port-ranges '*' \
  --destination-address-prefixes '*' --destination-port-ranges '*' --output none
run az network vnet subnet update -g "${RESOURCE_GROUP}" --vnet-name "${VNET}" -n "${SUBNET}" \
  --network-security-group "${NSG}" --output none

create_node() {  # a|b
  local node="$1" vm private_ip
  if [[ "${node}" == a ]]; then vm="${VM_A}"; private_ip="${NODE_A_IP}"; else vm="${VM_B}"; private_ip="${NODE_B_IP}"; fi
  local pip="${PREFIX}-${node}-pip" nic="${PREFIX}-${node}-nic" disk="${vm}-data"

  info "node ${node}: public IP, NIC (${private_ip}), data disk"
  if ! exists network public-ip show -g "${RESOURCE_GROUP}" -n "${pip}"; then
    run az network public-ip create -g "${RESOURCE_GROUP}" -n "${pip}" --location "${AZ_LOCATION}" \
      --sku Standard --allocation-method Static --version IPv4 --output none
  fi
  if ! exists network nic show -g "${RESOURCE_GROUP}" -n "${nic}"; then
    run az network nic create -g "${RESOURCE_GROUP}" -n "${nic}" --location "${AZ_LOCATION}" \
      --vnet-name "${VNET}" --subnet "${SUBNET}" --private-ip-address "${private_ip}" \
      --public-ip-address "${pip}" --accelerated-networking true --output none
  fi
  if ! exists disk show -g "${RESOURCE_GROUP}" -n "${disk}"; then
    run az disk create -g "${RESOURCE_GROUP}" -n "${disk}" --location "${AZ_LOCATION}" \
      --size-gb "${DATA_DISK_GB}" --sku "${DISK_SKU}" --tags project=urban-air role=data --output none
  fi

  info "node ${node}: VM ${vm}"
  if ! exists vm show -g "${RESOURCE_GROUP}" -n "${vm}"; then
    run az vm create -g "${RESOURCE_GROUP}" -n "${vm}" --location "${AZ_LOCATION}" \
      --size "${VM_SIZE}" --image "${VM_IMAGE}" --nics "${nic}" \
      --admin-username "${ADMIN_USER}" --authentication-type ssh --ssh-key-values "${SSH_PUBLIC_KEY_FILE}" \
      --os-disk-name "${vm}-os" --os-disk-size-gb "${OS_DISK_GB}" --storage-sku "${DISK_SKU}" \
      --os-disk-delete-option Delete --tags project=urban-air "node=${node}" --output none
  fi
  # LUN 0, no host caching (databases and HDFS write-heavy), survives deleting the VM.
  local attached
  attached="$(az vm show -g "${RESOURCE_GROUP}" -n "${vm}" \
    --query "storageProfile.dataDisks[?name=='${disk}'] | length(@)" --output tsv 2> /dev/null || echo 0)"
  if [[ "${attached}" == 0 ]]; then
    run az vm disk attach -g "${RESOURCE_GROUP}" --vm-name "${vm}" --name "${disk}" \
      --lun 0 --caching None --delete-option Detach --output none
  fi
  info "node ${node}: auto-shutdown at ${AUTO_SHUTDOWN_TIME} UTC"
  local email_args=()
  [[ -z "${NOTIFY_EMAIL:-}" ]] || email_args=(--email "${NOTIFY_EMAIL}")
  run az vm auto-shutdown -g "${RESOURCE_GROUP}" -n "${vm}" --time "${AUTO_SHUTDOWN_TIME}" "${email_args[@]}" --output none
}

create_node a
create_node b

portal_budget_steps() {
  cat <<STEPS
Create the budget by hand (it is only an alert, not a spending cap):
  Portal > Cost Management + Billing > Budgets > Add, scope: resource group ${RESOURCE_GROUP}
  amount ${BUDGET_USD} USD, monthly reset, alert conditions: Actual cost at ${BUDGET_ALERTS_USD} USD
  (as percentages of ${BUDGET_USD}: $(for usd in ${BUDGET_ALERTS_USD}; do awk -v u="${usd}" -v b="${BUDGET_USD}" 'BEGIN { printf "%.1f%% ", u * 100 / b }'; done)), send them to your e-mail address.
STEPS
}

info "budget ${BUDGET_NAME}"
if [[ -z "${NOTIFY_EMAIL:-}" ]]; then
  echo "NOTIFY_EMAIL is empty, so no alert could be delivered."
  portal_budget_steps
elif [[ "${DRY_RUN}" == 1 ]]; then
  echo "DRY-RUN: az rest PUT Microsoft.Consumption/budgets/${BUDGET_NAME} (resource group scope)"
else
  subscription_id="$(az account show --query id --output tsv)"
  start="$(date -u +%Y-%m-01T00:00:00Z)"
  end="$(date -u -d '+1 year' +%Y-%m-01T00:00:00Z)"
  body="$(mktemp)"
  trap 'rm -f "${body}"' EXIT
  python3 - "${BUDGET_USD}" "${BUDGET_ALERTS_USD}" "${NOTIFY_EMAIL}" "${start}" "${end}" > "${body}" <<'PY'
import json, sys
amount, alerts, email, start, end = float(sys.argv[1]), sys.argv[2].split(), sys.argv[3], sys.argv[4], sys.argv[5]
notifications = {}
for usd in alerts:
    notifications[f"Actual_{usd}_USD"] = {
        "enabled": True, "operator": "GreaterThan", "thresholdType": "Actual",
        "threshold": round(float(usd) * 100 / amount, 2), "contactEmails": [email], "locale": "en-us",
    }
print(json.dumps({"properties": {
    "category": "Cost", "amount": amount, "timeGrain": "Monthly",
    "timePeriod": {"startDate": start, "endDate": end}, "notifications": notifications}}))
PY
  scope="/subscriptions/${subscription_id}/resourceGroups/${RESOURCE_GROUP}"
  if az rest --method put --output none \
    --url "https://management.azure.com${scope}/providers/Microsoft.Consumption/budgets/${BUDGET_NAME}?api-version=2023-05-01" \
    --body "@${body}"; then
    echo "budget ${BUDGET_USD} USD created with alerts at ${BUDGET_ALERTS_USD} USD"
  else
    echo "WARNING: the budget API call failed."
    portal_budget_steps
  fi
fi

info "done"
if [[ "${DRY_RUN}" == 0 ]]; then
  log_cost_event start "${VM_A}" "created"
  log_cost_event start "${VM_B}" "created"
  echo "node a: ssh ${ADMIN_USER}@$(public_ip_of a)    node b: ssh ${ADMIN_USER}@$(public_ip_of b)"
fi
cat <<NEXT
Next: deploy/azure/ssh.sh a, then copy deploy/vm and the repository to both nodes and run
deploy/vm/bootstrap-node.sh (docs/deployment.md#first-day-runbook).
Deallocate with deploy/azure/stop.sh when you stop working.
NEXT
