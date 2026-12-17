#!/usr/bin/env bash
# ssh.sh a|b [command...]   SSH to node A (K3s server) or B (agent) with the configured key.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
[[ $# -ge 1 ]] || die "usage: ssh.sh a|b [command...]"
load_config
node="$1"
shift
vm="$(node_name "${node}")"
az_context > /dev/null
address="$(public_ip_of "${node,,}")"
[[ -n "${address}" ]] || die "no public IP for ${vm}"
exec ssh -i "${SSH_PRIVATE_KEY_FILE}" -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new \
  -o ServerAliveInterval=30 "${ADMIN_USER}@${address}" "$@"
