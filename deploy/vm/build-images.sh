#!/usr/bin/env bash
# Build every application image on node A and import it into K3s's containerd on BOTH
# nodes (the manifests use imagePullPolicy: Never, so a missing import fails visibly).
# Run on node A from the repository root:
#
#   deploy/vm/build-images.sh [--only crawler,spark-k8s,api,dashboard] [--no-peer] [--peer-ip 10.0.0.5] [--prune]
#
# Images and rough sizes (uncompressed, estimates until the first real build):
#   urban-air-quality-crawler:local     ~0.3 GiB   python:3.12-slim + pymongo/requests/kafka
#   urban-air-quality-spark:local       ~1.4 GiB   base for the next one; stays in Docker only
#   urban-air-quality-spark-k8s:local   ~1.6 GiB   + Kafka jars, GraphFrames jar, numpy/pandas/pyarrow, tini
#   urban-air-quality-api:local         ~0.3 GiB
#   urban-air-quality-dashboard:local   ~0.06 GiB  nginx + static build
# Disk: Docker's store (images + build cache) ~6-8 GiB on node A's OS disk, plus ~2.3 GiB
# per node in K3s's containerd. The 64 GiB OS disk has room; `--prune` frees Docker's cache
# after the import (the next build then re-downloads layers).
# Transfer to node B uses the node-link key from bootstrap-node.sh over the private network.
set -euo pipefail

die() { echo "ERROR: $*" >&2; exit 1; }
info() { echo "==> $*"; }

only="crawler,spark,spark-k8s,api,dashboard"
peer=1
peer_ip=10.0.0.5
peer_user="$(id -un)"
prune=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --only) only="$2"; shift 2 ;;
    --no-peer) peer=0; shift ;;
    --peer-ip) peer_ip="$2"; shift 2 ;;
    --peer-user) peer_user="$2"; shift 2 ;;
    --prune) prune=1; shift ;;
    -h | --help) sed -n '2,19p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) die "unknown option $1" ;;
  esac
done

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
[[ -f Dockerfile.spark && -f deploy/docker/Dockerfile.spark-k8s ]] || die "run from a repository checkout"
command -v docker > /dev/null || die "docker is not installed (bootstrap-node.sh a installs it; log in again for the group)"
docker info > /dev/null 2>&1 || die "cannot talk to Docker: log out and in again, or use sudo"
export DOCKER_BUILDKIT=1

wanted() { [[ ",${only}," == *",$1,"* ]]; }

declare -A built=()
build() {  # name, image, dockerfile, context
  wanted "$1" || return 0
  info "building $2"
  docker build -f "$3" -t "$2" "$4"
  built["$2"]=1
}
# Order matters: spark-k8s starts FROM the spark base.
build crawler urban-air-quality-crawler:local Dockerfile .
build spark urban-air-quality-spark:local Dockerfile.spark .
build spark-k8s urban-air-quality-spark-k8s:local deploy/docker/Dockerfile.spark-k8s deploy/docker
build api urban-air-quality-api:local api/Dockerfile .
build dashboard urban-air-quality-dashboard:local dashboard/Dockerfile dashboard

# The base image is only an intermediate: pods never run it.
import_images=()
for image in "${!built[@]}"; do
  [[ "${image}" == urban-air-quality-spark:local ]] || import_images+=("${image}")
done

ssh_peer=(ssh -i "${HOME}/.ssh/node_link" -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new "${peer_user}@${peer_ip}")
for image in "${import_images[@]}"; do
  info "importing ${image} on this node"
  docker save "${image}" | sudo k3s ctr -n k8s.io images import -
  if [[ "${peer}" == 1 ]]; then
    info "importing ${image} on ${peer_ip}"
    docker save "${image}" | "${ssh_peer[@]}" sudo k3s ctr -n k8s.io images import -
  fi
done

info "images known to K3s"
sudo k3s ctr -n k8s.io images ls -q | grep urban-air-quality || true
[[ "${peer}" == 0 ]] || "${ssh_peer[@]}" "sudo k3s ctr -n k8s.io images ls -q | grep urban-air-quality || true"
info "sizes in Docker"
docker image ls --format '{{.Repository}}:{{.Tag}} {{.Size}}' | grep '^urban-air-quality' || true
if [[ "${prune}" == 1 ]]; then
  info "pruning Docker's build cache"
  docker builder prune -f
fi
df -h / | tail -1
