#!/usr/bin/env bash
# shellcheck disable=SC2034  # names defined here are used by the scripts that source this file
# Shared helpers for the Azure scripts. Source it; do not run it.
#
# Nothing in deploy/azure was run by the author: read each script before its first
# use. Only create.sh, start.sh, stop.sh and destroy.sh change anything in Azure.

AZURE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${AZURE_DIR}/../.." && pwd)"

die() { echo "ERROR: $*" >&2; exit 1; }
info() { echo "==> $*"; }
need() { command -v "$1" > /dev/null 2>&1 || die "'$1' is not installed or not on PATH"; }

# Expand a leading ~ the way an interactive shell would.
expand_home() { local path="$1"; [[ "${path}" == "~"* ]] && path="${HOME}${path:1}"; printf '%s' "${path}"; }

load_config() {
  local file="${AZURE_CONFIG:-${AZURE_DIR}/config.env}"
  [[ -f "${file}" ]] || die "${file} not found: cp deploy/azure/config.env.example deploy/azure/config.env and edit it"
  # shellcheck disable=SC1090
  source "${file}"
  local name
  for name in AZ_LOCATION PREFIX RESOURCE_GROUP VNET_CIDR SUBNET_CIDR NODE_A_IP NODE_B_IP VM_SIZE VM_IMAGE \
    ADMIN_USER SSH_PUBLIC_KEY_FILE SSH_PRIVATE_KEY_FILE OS_DISK_GB DATA_DISK_GB DISK_SKU \
    AUTO_SHUTDOWN_TIME BUDGET_NAME BUDGET_USD BUDGET_ALERTS_USD COST_LOG; do
    [[ -n "${!name:-}" ]] || die "${name} is empty in ${file}"
  done
  SSH_PUBLIC_KEY_FILE="$(expand_home "${SSH_PUBLIC_KEY_FILE}")"
  SSH_PRIVATE_KEY_FILE="$(expand_home "${SSH_PRIVATE_KEY_FILE}")"
  [[ "${COST_LOG}" == /* ]] || COST_LOG="${REPO_ROOT}/${COST_LOG}"
  VNET="${PREFIX}-vnet"
  SUBNET="${PREFIX}-subnet"
  NSG="${PREFIX}-nsg"
  VM_A="${PREFIX}-a"
  VM_B="${PREFIX}-b"
  VMS=("${VM_A}" "${VM_B}")
  export AZURE_CORE_ONLY_SHOW_ERRORS=1
}

# Validate values that would otherwise surface late and expensively.
validate_config() {
  [[ -n "${OPERATOR_CIDR:-}" ]] || die "OPERATOR_CIDR is empty: SSH must be limited to your address (for example 203.0.113.7/32)"
  [[ "${OPERATOR_CIDR}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+/[0-9]+$ ]] || die "OPERATOR_CIDR must look like 203.0.113.7/32"
  [[ "${OPERATOR_CIDR}" != "0.0.0.0/0" && "${OPERATOR_CIDR}" != "*" ]] || die "OPERATOR_CIDR must not be open to the internet"
  [[ -f "${SSH_PUBLIC_KEY_FILE}" ]] || die "SSH public key ${SSH_PUBLIC_KEY_FILE} not found (ssh-keygen -t ed25519)"
  [[ "${AUTO_SHUTDOWN_TIME}" =~ ^[0-9]{4}$ ]] || die "AUTO_SHUTDOWN_TIME must be HHMM, for example 1500"
}

# Log in check and optional subscription selection. Prints the subscription NAME only.
az_context() {
  need az
  az account show --output none 2> /dev/null || die "not logged in: run 'az login'"
  if [[ -n "${AZ_SUBSCRIPTION:-}" ]]; then
    az account set --subscription "${AZ_SUBSCRIPTION}"
  fi
  info "subscription: $(az account show --query name --output tsv)"
}

public_ip_of() { az network public-ip show -g "${RESOURCE_GROUP}" -n "${PREFIX}-$1-pip" --query ipAddress --output tsv; }

power_state() {
  az vm get-instance-view -g "${RESOURCE_GROUP}" -n "$1" \
    --query "instanceView.statuses[?starts_with(code, 'PowerState/')].code | [0]" --output tsv 2> /dev/null || echo "missing"
}

node_name() {
  case "${1:-}" in
    a | A) echo "${VM_A}" ;;
    b | B) echo "${VM_B}" ;;
    *) die "node must be a or b" ;;
  esac
}

# One line per event: start, stop or note. Used to total the running hours.
log_cost_event() {
  local event="$1" vm="$2" detail="${3:-}"
  mkdir -p "$(dirname "${COST_LOG}")"
  [[ -s "${COST_LOG}" ]] || echo "timestamp_utc,event,vm,detail" > "${COST_LOG}"
  printf '%s,%s,%s,%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${event}" "${vm}" "${detail}" >> "${COST_LOG}"
}

# Running hours of one VM from paired start/stop rows of the cost log.
logged_hours() {
  [[ -s "${COST_LOG}" ]] || { echo 0; return; }
  awk -F, -v vm="$1" '
    function epoch(s,  cmd, out) { cmd = "date -u -d \"" s "\" +%s"; cmd | getline out; close(cmd); return out }
    $3 == vm && $2 == "start" { began = epoch($1) }
    $3 == vm && $2 == "stop" && began { total += epoch($1) - began; began = 0 }
    END { printf "%.2f\n", total / 3600 }' "${COST_LOG}"
}

# Planning estimate in USD for the whole window, from the RATE_* planning values.
estimate_cost() {
  awk -v vm="${RATE_VM_HOUR:-0.172}" -v e6="${RATE_E6_MONTH:-4.80}" -v e10="${RATE_E10_MONTH:-9.60}" \
    -v ip="${RATE_IP_HOUR:-0.005}" -v hours="${SESSION_HOURS_PER_DAY:-8}" -v days="${SESSION_DAYS:-14}" 'BEGIN {
      run = 2 * vm * hours * days
      disks = 2 * (e6 + e10) * (days * 24) / 730
      ips = 2 * ip * days * 24
      printf "VMs %.2f + disks %.2f + public IPs %.2f = %.2f USD (before the %s-%s USD allowance for transactions and egress)\n", run, disks, ips, run + disks + ips, 10, 15
    }'
}

confirm() {
  local prompt="$1"
  [[ "${ASSUME_YES:-0}" == 1 ]] && return 0
  [[ -t 0 ]] || die "no terminal to ask '${prompt}'; pass --yes to proceed"
  local reply
  read -r -p "${prompt} [y/N] " reply
  [[ "${reply}" == [yY] || "${reply}" == [yY][eE][sS] ]]
}
