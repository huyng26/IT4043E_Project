#!/usr/bin/env bash
# Open the cluster's UIs on this machine through SSH. Nothing is exposed publicly: node A
# runs `kubectl port-forward` on its loopback and SSH carries the ports to you.
#
#   tunnel.sh [--monitoring] [--kube]
#
#   http://localhost:8080   dashboard            http://localhost:8000   API (/docs)
#   http://localhost:4040   speed job Spark UI   http://localhost:18080  Spark History Server
#   http://localhost:3000   Grafana (--monitoring)   http://localhost:9090  Prometheus (--monitoring)
#   https://127.0.0.1:6443  Kubernetes API (--kube): copy /etc/rancher/k3s/k3s.yaml from node A
#                           and keep server: https://127.0.0.1:6443
# Node A keeps its kubeconfig in ~/.kube/config (bootstrap-node.sh a). Services that are not running are skipped. Ctrl-C closes everything.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
monitoring=0
kube=0
for arg in "$@"; do
  case "${arg}" in
    --monitoring) monitoring=1 ;;
    --kube) kube=1 ;;
    -h | --help) sed -n '2,12p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) die "unknown option ${arg}" ;;
  esac
done
load_config
az_context > /dev/null
address="$(public_ip_of a)"
[[ -n "${address}" ]] || die "no public IP for ${VM_A}"

# service/port pairs; the local and the node-A loopback port are the same number.
forwards=("dashboard:8080:8080" "api:8000:8000" "spark-speed-ui:4040:4040" "spark-history:18080:18080")
[[ "${monitoring}" == 1 ]] && forwards+=("grafana:3000:3000" "prometheus:9090:9090")

ssh_args=()
remote="trap 'kill \$(jobs -p) 2>/dev/null' EXIT; "
for entry in "${forwards[@]}"; do
  IFS=: read -r service port target <<< "${entry}"
  ssh_args+=(-L "${port}:127.0.0.1:${port}")
  remote+="(until kubectl -n urban-air port-forward --address 127.0.0.1 service/${service} ${port}:${target}; do sleep 5; done) & "
done
[[ "${kube}" == 1 ]] && ssh_args+=(-L "6443:127.0.0.1:6443")
remote+="wait"

info "tunnelling to ${VM_A} (${address}); Ctrl-C to stop"
exec ssh -i "${SSH_PRIVATE_KEY_FILE}" -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new \
  -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 "${ssh_args[@]}" "${ADMIN_USER}@${address}" "${remote}"
