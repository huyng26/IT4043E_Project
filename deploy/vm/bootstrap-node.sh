#!/usr/bin/env bash
# Prepare one fresh Ubuntu 24.04 VM and install K3s. Run it ON the VM, once per node, from
# the synced repository (deploy/azure/sync.sh):
#
#   deploy/vm/bootstrap-node.sh a                     # K3s server, builds images
#   deploy/vm/bootstrap-node.sh b --token-file ~/node-token [--authorize-key-file ~/node_link.pub]
#
# Idempotent: every step checks first, so rerunning after a failure or after a reboot is
# safe. It formats the data disk ONLY when it carries no signature at all, never touches
# a disk with a filesystem or partition table, and never writes the cluster token on a
# command line.
#
#   --token-file FILE       node b: file holding the server token (read, installed 0600, then removed)
#   --authorize-key-file F  node b: public key of node A, so image import can use ssh A -> B
#   --server-ip IP          K3s server address (default 10.0.0.4)
#   --node-ip IP            this node's private address (default 10.0.0.4 for a, 10.0.0.5 for b)
#   --data-disk-gb N        expected data disk size (default 128)
#   --no-docker             node a: skip installing Docker (images come from elsewhere)
#   --dry-run               print what would change, change nothing
#
# K3s version, flags and volume directories mirror docs/deployment.md and deploy/k3s/storage.yaml.
set -euo pipefail

K3S_VERSION="v1.34.13+k3s1"
DATA_MOUNT=/data
VOLUME_ROOT="${DATA_MOUNT}/urban-air"

die() { echo "ERROR: $*" >&2; exit 1; }
info() { echo "==> $*"; }

[[ $# -ge 1 ]] || die "usage: bootstrap-node.sh a|b [options]"
original_args=("$@")
node="$1"
shift
[[ "${node}" == a || "${node}" == b ]] || die "node must be a or b"

server_ip=10.0.0.4
node_ip=""
token_file=""
authorize_key_file=""
data_disk_gb=128
install_docker=1
dry_run=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --token-file) token_file="$2"; shift 2 ;;
    --authorize-key-file) authorize_key_file="$2"; shift 2 ;;
    --server-ip) server_ip="$2"; shift 2 ;;
    --node-ip) node_ip="$2"; shift 2 ;;
    --data-disk-gb) data_disk_gb="$2"; shift 2 ;;
    --no-docker) install_docker=0; shift ;;
    --dry-run) dry_run=1; shift ;;
    -h | --help) sed -n '2,24p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) die "unknown option $1" ;;
  esac
done
[[ -n "${node_ip}" ]] || { [[ "${node}" == a ]] && node_ip="${server_ip}" || node_ip=10.0.0.5; }
[[ "${node}" == a || -n "${token_file}" || "${dry_run}" == 1 ]] || die "node b needs --token-file (the server token, see the runbook)"

# Root is needed for everything below; keep the invoking user for kubeconfig and Docker.
if [[ "${EUID}" -ne 0 ]]; then
  exec sudo -E "${BASH_SOURCE[0]}" "${original_args[@]}"
fi
operator="${SUDO_USER:-$(logname 2> /dev/null || echo root)}"

run() {
  if [[ "${dry_run}" == 1 ]]; then echo "DRY-RUN: $*"; else "$@"; fi
}

# --- sanity -------------------------------------------------------------------------------
info "checking the machine"
. /etc/os-release
[[ "${ID}" == ubuntu && "${VERSION_ID}" == 24.04 ]] || die "expected Ubuntu 24.04, found ${PRETTY_NAME}"
[[ "$(uname -m)" == x86_64 ]] || die "expected x86_64"
mem_kib="$(awk '/MemTotal/ {print $2}' /proc/meminfo)"
[[ "${mem_kib}" -ge 15000000 ]] || die "expected about 16 GiB of RAM, found ${mem_kib} KiB"

# --- packages -----------------------------------------------------------------------------
info "packages"
export DEBIAN_FRONTEND=noninteractive
run apt-get update -qq
run apt-get install -y -qq --no-install-recommends curl ca-certificates chrony jq rsync e2fsprogs util-linux

# --- data disk ----------------------------------------------------------------------------
find_data_device() {
  local link=/dev/disk/azure/scsi1/lun0
  if [[ -e "${link}" ]]; then readlink -f "${link}"; return; fi
  # Fallback: the one unmounted whole disk of the expected size.
  local bytes=$((data_disk_gb * 1024 * 1024 * 1024)) candidates=()
  while read -r name size type; do
    [[ "${type}" == disk && "${size}" == "${bytes}" ]] || continue
    [[ -z "$(lsblk -nr -o MOUNTPOINT "/dev/${name}" | tr -d '[:space:]')" ]] && candidates+=("/dev/${name}")
  done < <(lsblk -bdnr -o NAME,SIZE,TYPE)
  [[ "${#candidates[@]}" -eq 1 ]] || die "cannot identify the ${data_disk_gb} GiB data disk (/dev/disk/azure/scsi1/lun0 missing, ${#candidates[@]} candidates)"
  echo "${candidates[0]}"
}

info "data disk -> ${DATA_MOUNT}"
if findmnt -n "${DATA_MOUNT}" > /dev/null 2>&1; then
  echo "${DATA_MOUNT} is already mounted from $(findmnt -n -o SOURCE "${DATA_MOUNT}")"
else
  device="$(find_data_device)"
  [[ -b "${device}" ]] || die "${device} is not a block device"
  size_bytes="$(lsblk -bdnr -o SIZE "${device}")"
  [[ "${size_bytes}" -ge $((data_disk_gb * 1024 * 1024 * 1024 * 95 / 100)) ]] || die "${device} is only ${size_bytes} bytes; refusing"
  [[ "$(lsblk -nr -o TYPE "${device}" | grep -c part || true)" == 0 ]] || die "${device} has partitions; refusing to touch it"
  fs_type="$(blkid -o value -s TYPE "${device}" 2> /dev/null || true)"
  if [[ -z "${fs_type}" ]]; then
    # No filesystem. Format only if there is no signature of any kind (RAID, LVM, partition table).
    [[ -z "$(wipefs --no-act --parsable "${device}")" ]] || die "${device} has an unrecognised signature; refusing to format"
    info "formatting ${device} as ext4 (it is empty)"
    run mkfs.ext4 -q -L urban-air-data "${device}"
  else
    echo "${device} already holds a ${fs_type} filesystem; keeping its data"
    [[ "${fs_type}" == ext4 ]] || die "expected ext4, found ${fs_type}"
  fi
  uuid=DRY-RUN-UUID
  if [[ "${dry_run}" == 0 ]]; then uuid="$(blkid -o value -s UUID "${device}")"; fi
  run mkdir -p "${DATA_MOUNT}"
  # While nothing is mounted the mount point is immutable: if the disk ever fails to attach,
  # writes fail instead of silently filling the OS disk and looking like a first install.
  if [[ -z "$(ls -A "${DATA_MOUNT}")" ]]; then run chattr +i "${DATA_MOUNT}"; fi
  if ! grep -q "UUID=${uuid}" /etc/fstab; then
    echo "UUID=${uuid} ${DATA_MOUNT} ext4 defaults,nofail,noatime,x-systemd.device-timeout=30 0 2" |
      run tee -a /etc/fstab > /dev/null
  fi
  run systemctl daemon-reload
  run mount "${DATA_MOUNT}"
fi
if [[ "${dry_run}" == 0 ]]; then
  findmnt -n "${DATA_MOUNT}" > /dev/null || die "${DATA_MOUNT} is not mounted"
fi

info "volume directories (deploy/k3s/storage.yaml)"
if [[ "${node}" == a ]]; then dirs=(kafka hdfs-namenode hdfs-datanode); else dirs=(mongodb hdfs-datanode); fi
for dir in "${dirs[@]}"; do run mkdir -p "${VOLUME_ROOT}/${dir}"; done
run chmod 0755 "${VOLUME_ROOT}"
[[ "${dry_run}" == 1 ]] || df -h "${DATA_MOUNT}" | tail -1

# --- kernel, limits, swap, time -----------------------------------------------------------
info "kernel settings"
if [[ "${dry_run}" == 0 ]]; then
  cat > /etc/sysctl.d/99-urban-air.conf <<'SYSCTL'
# Kafka segment files, MongoDB and HDFS: many memory maps, descriptors and connections.
vm.max_map_count = 262144
vm.swappiness = 1
vm.overcommit_memory = 1
fs.file-max = 2097152
fs.inotify.max_user_instances = 8192
fs.inotify.max_user_watches = 1048576
net.core.somaxconn = 4096
net.ipv4.ip_local_port_range = 10240 65000
kernel.panic = 10
SYSCTL
  cat > /etc/security/limits.d/99-urban-air.conf <<'LIMITS'
* soft nofile 1048576
* hard nofile 1048576
root soft nofile 1048576
root hard nofile 1048576
LIMITS
  # MongoDB recommends transparent huge pages off.
  cat > /etc/systemd/system/disable-thp.service <<'THP'
[Unit]
Description=Disable transparent huge pages (MongoDB)
After=sysinit.target local-fs.target
[Service]
Type=oneshot
ExecStart=/bin/sh -c 'echo never > /sys/kernel/mm/transparent_hugepage/enabled; echo never > /sys/kernel/mm/transparent_hugepage/defrag'
[Install]
WantedBy=basic.target
THP
  mkdir -p /etc/systemd/journald.conf.d
  printf '[Journal]\nSystemMaxUse=500M\n' > /etc/systemd/journald.conf.d/urban-air.conf
fi
run sysctl --system > /dev/null
run systemctl daemon-reload
run systemctl enable --now disable-thp.service
run systemctl restart systemd-journald

info "swap off, time sync"
run swapoff -a
run sed -i.bak '/^[^#].*[[:space:]]swap[[:space:]]/ s/^/# disabled by urban-air: /' /etc/fstab
run timedatectl set-timezone UTC
run systemctl enable --now chrony
[[ "${dry_run}" == 1 ]] || chronyc tracking | grep -E 'Leap status|System time' || true

# --- K3s ----------------------------------------------------------------------------------
install_k3s() {
  local installer=/usr/local/share/k3s-install.sh
  if [[ ! -f "${installer}" ]]; then
    run curl -fsSL https://get.k3s.io -o "${installer}"
    run chmod 0755 "${installer}"
  fi
  # Reserve capacity for the OS and K3s itself; docs/deployment.md budgets 0.75 vCPU and 2 GiB.
  local common=(--node-ip "${node_ip}" --node-label "urban-air/node=${node}"
    "--kubelet-arg=system-reserved=cpu=250m,memory=512Mi"
    "--kubelet-arg=kube-reserved=cpu=250m,memory=512Mi"
    "--kubelet-arg=eviction-hard=memory.available<400Mi,nodefs.available<10%")
  if [[ "${node}" == a ]]; then
    if systemctl is-active --quiet k3s; then echo "k3s server is already running"; return; fi
    info "installing K3s ${K3S_VERSION} server (Traefik and the service load balancer are not needed)"
    run env INSTALL_K3S_VERSION="${K3S_VERSION}" INSTALL_K3S_SKIP_START=false "${installer}" server \
      "${common[@]}" --advertise-address "${node_ip}" --tls-san "${node_ip}" \
      --write-kubeconfig-mode 600 --disable traefik --disable servicelb
  else
    if systemctl is-active --quiet k3s-agent; then echo "k3s agent is already running"; return; fi
    [[ "${dry_run}" == 1 || -s "${token_file}" ]] || die "token file ${token_file} is missing or empty"
    # K3s reads the token from this file; it never appears in a process list or in history.
    run install -d -m 0700 /etc/rancher/k3s
    run install -m 0600 "${token_file}" /etc/rancher/k3s/agent-token
    info "installing K3s ${K3S_VERSION} agent -> https://${server_ip}:6443"
    run env INSTALL_K3S_VERSION="${K3S_VERSION}" K3S_URL="https://${server_ip}:6443" \
      "${installer}" agent "${common[@]}" --token-file /etc/rancher/k3s/agent-token
    run shred -u "${token_file}"
  fi
}
info "K3s"
install_k3s

if [[ "${node}" == a && "${dry_run}" == 0 ]]; then
  info "waiting for the server and giving ${operator} a kubeconfig"
  for _ in $(seq 60); do k3s kubectl get nodes > /dev/null 2>&1 && break; sleep 2; done
  k3s kubectl wait --for=condition=Ready "node/$(hostname)" --timeout=180s
  home="$(getent passwd "${operator}" | cut -d: -f6)"
  install -d -m 0700 -o "${operator}" -g "$(id -gn "${operator}")" "${home}/.kube"
  install -m 0600 -o "${operator}" -g "$(id -gn "${operator}")" /etc/rancher/k3s/k3s.yaml "${home}/.kube/config"
  # Link key for node A -> node B (image import). Only the public half ever leaves this node.
  if [[ ! -f "${home}/.ssh/node_link" ]]; then
    sudo -u "${operator}" ssh-keygen -q -t ed25519 -N '' -C "urban-air node link" -f "${home}/.ssh/node_link"
  fi
  echo "node A public link key (authorize it on node B with --authorize-key-file):"
  cat "${home}/.ssh/node_link.pub"
  echo "server token file for node B: /var/lib/rancher/k3s/server/node-token (see the runbook; do not paste it into a command line)"
fi

if [[ "${node}" == b && -n "${authorize_key_file}" && "${dry_run}" == 0 ]]; then
  home="$(getent passwd "${operator}" | cut -d: -f6)"
  install -d -m 0700 -o "${operator}" -g "$(id -gn "${operator}")" "${home}/.ssh"
  touch "${home}/.ssh/authorized_keys"
  grep -qxF "$(cat "${authorize_key_file}")" "${home}/.ssh/authorized_keys" || cat "${authorize_key_file}" >> "${home}/.ssh/authorized_keys"
  echo "authorized node A's link key for ${operator}"
fi

# --- Docker for image builds (node A only) ------------------------------------------------
if [[ "${node}" == a && "${install_docker}" == 1 ]]; then
  info "Docker (image builds only; K3s keeps its own containerd)"
  run apt-get install -y -qq --no-install-recommends docker.io docker-buildx
  run usermod -aG docker "${operator}"
fi

info "bootstrap of node ${node} finished"
if [[ "${node}" == a ]]; then
  echo "Next: copy the server token to node B, bootstrap node B, then deploy/vm/build-images.sh"
else
  echo "Next, on node A: kubectl get nodes -o wide && kubectl get nodes -L urban-air/node"
fi
echo "Log out and in again (or run 'newgrp docker') to use Docker without sudo."
