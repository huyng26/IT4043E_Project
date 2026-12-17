#!/usr/bin/env bash
# Read-only checks before create.sh. Changes nothing in Azure.
#   1. you are logged in and know which subscription is used
#   2. quota for the Standard DASv5 family (and regional vCPUs) covers 2 x D4as_v5 = 8 vCPU
#   3. the VM size exists in the region
#   4. real prices for the VM and disk meters, saved as evidence (Azure Retail Prices API)
#   5. budget summary against the USD ceiling
# Exits non-zero when quota is insufficient or the size is unavailable.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() { echo "usage: preflight.sh [--skip-prices]"; }
skip_prices=0
for arg in "$@"; do
  case "${arg}" in
    --skip-prices) skip_prices=1 ;;
    -h | --help) usage; exit 0 ;;
    *) usage; exit 2 ;;
  esac
done

load_config
need python3
az_context
problems=0
problem() { echo "PROBLEM: $*"; problems=$((problems + 1)); }

info "configuration"
echo "region ${AZ_LOCATION}, resource group ${RESOURCE_GROUP}, size ${VM_SIZE}, nodes ${NODE_A_IP} / ${NODE_B_IP}"
[[ -n "${OPERATOR_CIDR:-}" ]] || problem "OPERATOR_CIDR is empty (SSH allow-list)"
[[ -f "${SSH_PUBLIC_KEY_FILE}" ]] || problem "SSH public key ${SSH_PUBLIC_KEY_FILE} not found"

info "vCPU quota in ${AZ_LOCATION} (need 8 for two ${VM_SIZE})"
need_vcpus=8
family="standardDASv5Family"
usage_json="$(az vm list-usage --location "${AZ_LOCATION}" --output json)"
quota_program='
import json, sys
name, label, need = sys.argv[1], sys.argv[2], int(sys.argv[3])
rows = [r for r in json.load(sys.stdin) if r["name"]["value"] == name]
if not rows:
    print(f"{label}: no quota row named {name}")
    sys.exit(1)
used, limit = int(rows[0]["currentValue"]), int(rows[0]["limit"])
free = limit - used
print(f"{label}: {used} used of {limit}, {free} free")
sys.exit(0 if free >= need else 1)
'
check_quota() {  # quota name, label
  python3 -c "${quota_program}" "$1" "$2" "${need_vcpus}" <<< "${usage_json}"
}
check_quota "${family}" "Standard DASv5 family" || problem "not enough ${family} vCPU quota: request an increase in the portal (Quotas) before create.sh"
check_quota "cores" "Total regional vCPUs" || problem "not enough total regional vCPU quota"

info "size availability"
if [[ "$(az vm list-skus --location "${AZ_LOCATION}" --size "${VM_SIZE}" --resource-type virtualMachines \
  --query "[?restrictions[?type=='Location']] | length(@)" --output tsv)" != 0 ]]; then
  problem "${VM_SIZE} is restricted for this subscription in ${AZ_LOCATION}; pick another region"
else
  echo "${VM_SIZE} is offered in ${AZ_LOCATION}"
fi

if [[ "${skip_prices}" == 0 ]]; then
  info "prices (Azure Retail Prices API, no login needed)"
  need curl
  out_dir="${REPO_ROOT}/data/outputs/azure"
  mkdir -p "${out_dir}"
  stamp="$(date -u +%Y%m%dT%H%M%SZ)"
  prices="${out_dir}/prices-${AZ_LOCATION}-${stamp}.json"
  filter_vm="armRegionName eq '${AZ_LOCATION}' and armSkuName eq '${VM_SIZE}' and priceType eq 'Consumption' and serviceName eq 'Virtual Machines'"
  filter_disk="armRegionName eq '${AZ_LOCATION}' and serviceName eq 'Storage' and priceType eq 'Consumption' and contains(productName, 'Standard SSD Managed Disks')"
  filter_ip="armRegionName eq '${AZ_LOCATION}' and serviceName eq 'Virtual Network' and priceType eq 'Consumption' and contains(productName, 'IP Addresses')"
  fetch() { curl -fsS --get 'https://prices.azure.com/api/retail/prices' --data-urlencode "\$filter=$1"; }
  {
    echo '{"vm":'; fetch "${filter_vm}"; echo ',"disks":'; fetch "${filter_disk}"; echo ',"public_ips":'; fetch "${filter_ip}"; echo '}'
  } > "${prices}" || problem "price lookup failed (network?); rerun or use --skip-prices"
  if [[ -s "${prices}" ]]; then
    python3 - "${prices}" "${VM_SIZE}" <<'PY' || true
import json, sys
data = json.load(open(sys.argv[1]))
def rows(key, keep):
    return [i for i in data[key]["Items"] if keep(i)]
vm = rows("vm", lambda i: "Windows" not in i["productName"] and "Spot" not in i["skuName"]
          and "Low Priority" not in i["skuName"] and i["type"] == "Consumption")
for i in vm:
    print(f"VM    {i['productName']} | {i['skuName']} | {i['meterName']}: {i['retailPrice']} {i['currencyCode']}/{i['unitOfMeasure']}")
for i in rows("disks", lambda i: i["skuName"] in ("E6 LRS", "E10 LRS") and "Disk" in i["meterName"]
               and "Mount" not in i["meterName"] and "Operations" not in i["meterName"]):
    print(f"DISK  {i['skuName']} | {i['meterName']}: {i['retailPrice']} {i['currencyCode']}/{i['unitOfMeasure']}")
for i in rows("public_ips", lambda i: "Standard" in i["skuName"] and ("Static" in i["meterName"] or "IPv4" in i["meterName"])):
    print(f"IP    {i['skuName']} | {i['meterName']}: {i['retailPrice']} {i['currencyCode']}/{i['unitOfMeasure']}")
if not vm:
    print("WARNING: no VM meter matched; read the saved JSON and update RATE_VM_HOUR yourself")
PY
    echo "saved ${prices} (keep it with the deployment evidence)"
  fi
fi

info "budget summary"
estimate_cost
echo "ceiling ${BUDGET_USD} USD, alerts at ${BUDGET_ALERTS_USD} USD (stop optional workloads at 60)"
echo "A stopped-but-allocated VM still bills compute: always deallocate with stop.sh."

if [[ "${problems}" -gt 0 ]]; then
  echo "preflight FAILED: ${problems} problem(s)"
  exit 1
fi
echo "preflight passed: nothing was created"
