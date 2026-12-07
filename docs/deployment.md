# Kubernetes deployment and Azure budget

**Status: P3 manifests exist in [`deploy/k3s`](../deploy/k3s) and pass offline
validation. They have never run on a cluster and nothing is provisioned.**
Use local development until contracts and images are ready; consume the two-week
cloud window primarily for integration, assessment and demonstration.

## Candidate topology

- Two Linux `Standard_D4as_v5` VMs: 4 vCPU and 16 GiB RAM each.
- One K3s server/control-plane that also runs workloads, plus one agent.
- Same region and private network; distinct hostnames and fixed internal addresses.
- Per VM: 64-GiB Standard SSD OS disk and 128-GiB Standard SSD data disk.
- One Kafka broker, one MongoDB instance, one HDFS NameNode, two DataNodes on
  different nodes; HDFS replication factor 2.
- Spark applications use Kubernetes drivers/executors. Demonstrate at least two
  executors across the nodes; Compose `local[2]` does not meet that requirement.

D4as_v5 capacity is documented by
[Azure](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/general-purpose/dasv5-series).
K3s minimum resources exclude application workloads; the capacity plan below is
a hypothesis requiring measurement, not a fit guarantee.
[K3s requirements](https://docs.k3s.io/installation/requirements)

This cluster is not HA. Replicated HDFS blocks do not remove the single NameNode,
control-plane, Kafka or MongoDB failure domains.

## Workload placement

| Component | Initial placement | Persistence |
| --- | --- | --- |
| K3s server, Kafka, NameNode | Node A | Separate directories on persistent disks |
| K3s agent, MongoDB | Node B | Persistent data disk |
| DataNodes | One per node, anti-affinity | Separate HDFS block directories |
| Speed driver/executors | Driver on available node; executor spread | Durable query checkpoints |
| Raw archiver | Independent worker/query | HDFS files/manifests and separate checkpoint |
| Collector/API/UI | Available node with bounded requests | Durable collector state in MongoDB |
| Batch/ML | On-demand jobs | Versioned HDFS/Mongo outputs |

Use stable service DNS, StatefulSets or equivalent stable identity for persistent
services, Deployments for stateless services, and Jobs for bounded work. P3 chooses
and documents the concrete Spark submission method; a Spark operator is optional,
not another mandatory dependency.

## Manifests in `deploy/k3s`

| Path | Content |
| --- | --- |
| `kustomization.yaml` | Everything that runs permanently; `kubectl apply -k deploy/k3s` |
| `storage.yaml` | Five node-bound, retained volumes on the data disks |
| `kafka.yaml`, `mongodb.yaml`, `hdfs.yaml` | Data services, cluster-internal only |
| `init-jobs.yaml`, `config/` | Idempotent topics, HDFS directory and MongoDB schema |
| `spark-speed.yaml`, `archiver.yaml` | Existing speed job; live raw archiver |
| `collector.yaml`, `serving.yaml` | Crawler (0 replicas by default), API, dashboard |
| `jobs/batch`, `jobs/archive-experiment` | On-demand Jobs, applied separately |
| `secrets/*.env.example` | Secret templates; real values stay outside the repository |
| `scripts/preflight.sh` | Read-only checks before applying |

[Operations](operations.md) has the install, start and stop commands.

### Spark submission method

The driver pod runs the existing `python -m <module>` command in **client mode**
with `SPARK_MASTER=k8s://https://kubernetes.default.svc:443`. Spark then creates two
executor pods through the namespaced `spark-driver` role. No operator and no change
to the job code is needed, and executors are removed with their driver pod.
`config/spark-cluster.conf` sets two executors of 1 CPU and 3 GiB;
`config/executor-template.yaml` refuses to schedule both on one node.

The archiver deliberately uses local mode in one small pod, so it keeps archiving
while the speed job is paused. It is not part of the distribution demonstration.

`deploy/docker/Dockerfile.spark-k8s` adds the Kafka connector jars, an executor
entrypoint and a pod init process to the existing Spark image.

### Image lock

| Image | Version | Source |
| --- | --- | --- |
| `apache/kafka` | 3.9.1, digest-pinned | Docker Hub |
| `mongo` | 8.0.34, digest-pinned | Docker Hub |
| `apache/hadoop` | 3.3.6, digest-pinned; Spark's client is 3.3.4 | Docker Hub |
| `urban-air-quality-spark-k8s:local` | Spark 3.5.8, Java 17, Python 3.11 | Built and imported on both nodes |
| `urban-air-quality-crawler:local` | `Dockerfile` | Built and imported |
| `urban-air-quality-api:local`, `-dashboard:local` | P6 Dockerfiles | Built and imported |

Local images use `imagePullPolicy: Never`, so a missing import fails visibly and can
never pull a stranger's image of the same name. Planned K3s version:
`v1.34.13+k3s1`; the manifests validate against the Kubernetes 1.34 schemas.

## Initial cluster resource envelope

The cluster totals 8 vCPU/32 GiB; Kubernetes allocatable is lower. Start with:

| Workload group | CPU request, cluster total | RAM request | RAM limit/budget |
| --- | --- | --- | --- |
| OS/K3s/system reserve | 1.5 vCPU reserved | 4 GiB reserved | 4 GiB budget |
| Kafka | 0.5 | 1 GiB | 2 GiB |
| MongoDB | 0.5 | 2 GiB | 3 GiB |
| NameNode + two DataNodes | 0.6 | 2.5 GiB | 4 GiB |
| Collector + API + UI | 0.4 | 1 GiB | 1.5 GiB |
| Active Spark driver | 0.3 | 1 GiB | 1.5 GiB |
| Two active Spark executors | 2.0 | 6 GiB total | 8 GiB including overhead |
| Archive worker/query envelope | 0.6 | 1.5 GiB | 2.5 GiB |
| Remaining headroom | About 1.6 vCPU | About 13 GiB | About 5.5 GiB at listed limits |

The manifests stay within these numbers (`tests/test_deploy.py` checks totals and the
worst-case placement on one node), but real usage is unmeasured. JVM heap must fit inside container
memory with Python/native/overhead allowance. Pin MongoDB cache and JVM heaps to
avoid consuming the node. Verify **per-node** placement/allocatable, not just totals.
The initial Spark executor envelope is roughly 1 vCPU, 3-GiB working memory and
1-GiB overhead each; P3 tests determine safe settings.

Run one heavy two-executor workload at a time. Drain/pause the speed job for
large batch/ML runs if necessary while retaining raw input/archive progress.
Run normal/noisy replays sequentially from identical saved artifacts when needed.
Measure archive lag during contention; never silently allow retention to overtake it.

If memory, disk or CPU gates fail, reduce sample/replay rate and concurrency first.
Resizing requires a revised quote that still fits USD 80.

## Storage design

K3s local persistent volumes are node-bound. Pod recreation can reuse their data,
but moving a pod to another node does not copy its volume. Encode node affinity
and an explicit recovery plan. Do not place authoritative data on ephemeral paths.

The two 128-GiB data disks are shared by Kafka/Mongo/HDFS needs; they are not
256 GiB of usable replicated HDFS capacity. Replication 2, other services,
filesystem overhead and retained generations reduce usable space substantially.
Set per-service quotas/alerts and reserve at least 25% free space.

Keep NameNode metadata, K3s datastore, MongoDB data and checkpoints backed up.
DataNode replication is not a NameNode backup. Export essential snapshots,
manifests, reports and models off-cluster before teardown.

| Volume | Node | Path under `/data/urban-air` | Budget |
| --- | --- | --- | --- |
| Kafka | a | `kafka` | 25 GiB |
| NameNode | a | `hdfs-namenode` | 5 GiB |
| DataNode 0 / 1 | a / b | `hdfs-datanode` | 40 GiB each |
| MongoDB | b | `mongodb` | 30 GiB |

Kubernetes does not enforce these sizes on local volumes. HDFS itself keeps 32 GiB
per disk free.

Kafka uses three partitions and one replica. Every topic, including the experiment
topics, retains seven days and at most 1 GiB per partition (about 24 GiB in total).
Existing topics are never altered. P3.7 must revisit this with measured disk use and
archive lag; if retention overtakes the archiver, it stops with a gap error.

## Budget estimate

Planning reference: **East US, USD, Linux pay-as-you-go, checked 2026-12-02**.
Verify actual region, subscription eligibility, quota and SKU price before any
deployment. Use the
[Azure Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices)
and save the exact returned meter rows with the deployment evidence.

| Item | Planning rate | 14-day estimate |
| --- | --- | --- |
| 2 × D4as_v5, 84–112 running hours each | USD 0.172/VM-hour | USD 28.90–38.53 |
| 2 × E6 64-GiB OS + 2 × E10 128-GiB data SSD | USD 4.80 and 9.60/disk-month | About USD 13.26 |
| Up to 2 Standard static IPv4 addresses | USD 0.005/address-hour | About USD 3.36 |
| Storage transactions/mount meters, egress, small backups, variance | Reserved allowance | USD 10–15 |
| **Total planning range** | | **About USD 56–71** |

Disk estimate uses 336/730 of monthly capacity pricing and is approximate.
The compute meter is **Virtual Machines Dasv5 Series**, not the similarly named
Cloud Services product. Exclude Windows, Spot and reservation rates when comparing.

This leaves roughly USD 9–24 below the USD 80 ceiling; it does not guarantee the
bill. No paid load balancer, NAT gateway, managed monitoring workspace, ACR or AKS
service is assumed. Adding one requires an explicit revised estimate. Use an
appropriate existing/free image registry or deliberate image import.

Plan outbound connectivity explicitly; do not assume implicit default outbound
access. The estimate allows two public IPs, while inbound access remains restricted.
Keep service traffic internal and avoid bulk cross-region transfers.

## Cost controls

- Record actual running hours and forecast remaining disk/IP/storage charges daily.
- Alert at USD 40, 60 and 70; stop optional workloads at 60.
- At 70, pause new cloud sessions unless the projected all-in remaining cost fits
  below 80 with reserve. Use local work if it does not.
- Deallocate both VMs after each 6–8-hour session and verify their power states.
- Account for startup/shutdown time and retained resources beyond day 14.
- Budget alerts are not a hard spending cap and can lag usage; monitor manually.
  [Azure budget behavior](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/tutorial-acm-create-budgets)

A stopped-but-allocated VM can still incur compute charges. Deallocation stops
compute billing, while retained disks and other resources remain billable.
[VM billing states](https://learn.microsoft.com/en-us/azure/virtual-machines/states-billing)

## Access, secrets and versions

Restrict SSH/Kubernetes API access to operator addresses; keep Kafka, MongoDB and
HDFS private. Prefer an SSH tunnel for a short demo or explicitly configured HTTPS
ingress. Do not expose the unauthenticated Compose setup.

Use Kubernetes Secrets with least-privilege service access, no keys in manifests,
restricted kubeconfig and sanitized logs. Processor identities cannot mount/read
evaluator manifests.

Start compatibility work from the existing Spark 3.5.8/Java 17, Kafka 3.9.1 and
MongoDB 8.0 stack. The image lock above pins the Hadoop, Spark and connector versions; P3.2 must
confirm that combination on a real cluster. Do not choose floating latest tags.

## Deployment gate

Before spending: exact quote/quota, authorized resource group/region, tested
images/manifests, volume map, resource requests, private connectivity, backup/
recovery procedure and deallocation procedure must be concrete and reviewable.
No environment-specific region or subscription ID is assumed by this document.
