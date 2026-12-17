#!/usr/bin/env bash
# Copy the working tree (tracked AND uncommitted files, honouring .gitignore, so no
# secrets, data or node_modules) to ~/urban-air on one node or both.
#
#   sync.sh [a|b|both]      default: both
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
target="${1:-both}"
load_config
need rsync
need git
az_context > /dev/null

sync_node() {
  local node="$1" address
  address="$(public_ip_of "${node}")"
  [[ -n "${address}" ]] || die "no public IP for node ${node}"
  info "syncing to node ${node} (${address})"
  (cd "${REPO_ROOT}" && git ls-files -z --cached --others --exclude-standard) |
    rsync -az --delete-excluded --from0 --files-from=- \
      -e "ssh -i ${SSH_PRIVATE_KEY_FILE} -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new" \
      "${REPO_ROOT}/" "${ADMIN_USER}@${address}:urban-air/"
}
case "${target}" in
  a | b) sync_node "${target}" ;;
  both) sync_node a; sync_node b ;;
  *) die "usage: sync.sh [a|b|both]" ;;
esac
echo "Done. On the node: cd ~/urban-air"
