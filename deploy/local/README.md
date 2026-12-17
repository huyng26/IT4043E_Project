# Local rehearsal on one node

Purpose: practise the install, the jobs and the shutdown procedure **before** the paid VMs
exist, and catch manifest mistakes for free. It is a one-node approximation: replication 1,
one executor, no node failure, no network between nodes. It proves nothing about the two-node
distribution requirement; only the Azure cluster does.

> Nothing here has been run by the author: the development machine has too little RAM. Treat
> the first run as part of the test and fix this page where it is wrong.

## Requirements

- Linux or macOS, Docker, `k3d` v5, `kubectl`, **16 GiB of RAM or more** (the stack's memory
  limits add up to about 13 GiB; the requests used for scheduling are about 8 GiB) and 30 GiB of
  free disk. Close other heavy applications.
- Nothing is installed by this repository.

## Steps (run from the repository root)

```sh
# 1. Images (about 8 GiB of Docker disk; see deploy/vm/build-images.sh for sizes)
docker build -t urban-air-quality-crawler:local .
docker build -f Dockerfile.spark -t urban-air-quality-spark:local .
docker build -f deploy/docker/Dockerfile.spark-k8s -t urban-air-quality-spark-k8s:local deploy/docker
docker build -f api/Dockerfile -t urban-air-quality-api:local .
docker build -t urban-air-quality-dashboard:local dashboard

# 2. Cluster with /data on the host and the node labelled urban-air/node=a
mkdir -p ~/urban-air-k3d-data/urban-air/{kafka,hdfs-namenode,hdfs-datanode,mongodb}
k3d cluster create --config deploy/local/k3d-config.yaml
k3d image import -c urban-air urban-air-quality-crawler:local urban-air-quality-spark-k8s:local \
  urban-air-quality-api:local urban-air-quality-dashboard:local

# 3. Secrets, then the one-time HDFS format permission (same as the Azure first install)
kubectl apply -f deploy/k3s/namespace.yaml
mkdir -p ~/urban-air-secrets   # fill copies of deploy/k3s/secrets/*.env.example (not in Git)
for name in mongo-admin mongo-app mongo-reader openaq; do
  kubectl -n urban-air create secret generic "$name" --from-env-file="$HOME/urban-air-secrets/$name.env"
done
kubectl -n urban-air create configmap hdfs-bootstrap --from-literal=HDFS_ALLOW_FORMAT=true

# 4. Install the reduced overlay and wait
deploy/k3s/scripts/preflight.sh      # reports the second node label as a problem: expected here
kubectl apply -k deploy/k3s/overlays/single-node
kubectl -n urban-air wait --for=condition=complete job/init-topics job/init-hdfs job/init-schema --timeout=20m
kubectl -n urban-air delete configmap hdfs-bootstrap

# 5. Work as on Azure: docs/deployment.md#first-day-runbook (skip the VM steps)
deploy/k3s/scripts/run-job.sh batch --pause-speed
deploy/k3s/scripts/collect-evidence.sh

# 6. Tear down (the data folder stays; delete it by hand when you are sure)
k3d cluster delete urban-air
```

`preflight.sh` expects two nodes and the label `urban-air/node=b`; on one node those two lines
are the only expected problems. `check-health.sh` works unchanged, except that the node-B disk
check reads the second DataNode and will report it as unreadable.

## What differs from Azure

| | Azure (two nodes) | This overlay |
| --- | --- | --- |
| DataNodes, HDFS replication | 2, 2 | 1, 1 |
| Spark executors | 2, one per node | 1 |
| MongoDB node | b | a (same node) |
| Resource requests | `deploy/k3s` | smaller for Kafka, MongoDB, archiver |
| HDFS reserved free space | 32 GiB | 2 GiB |

The overlay's configuration copies live in `deploy/k3s/overlays/single-node/`;
`tests/test_deploy.py` checks that they differ from the base only in these settings.
