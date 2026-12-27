# Deployment and operations

**Status: the manifests in [`deploy/k3s`](../deploy/k3s), the Azure scripts in
[`deploy/azure`](../deploy/azure), the VM scripts in [`deploy/vm`](../deploy/vm) and the
images in [`deploy/docker`](../deploy/docker) are written and checked offline only. None of
them has run: no VM exists, no image was built, no cluster was started and no `az` command
was executed.** Treat the first day as the test of this page and correct it as you go.
Use local development until contracts and images are ready; consume the two-week
cloud window primarily for integration, assessment and demonstration. The step-by-step
sequence is the [first-day runbook](#first-day-runbook).

## Candidate topology

- Two Ubuntu Server 24.04 LTS (x64, Gen2) `Standard_D4as_v5` VMs: 4 vCPU and 16 GiB RAM
  each, SSH-key login only. Names come from `deploy/azure/config.env`
  (`urban-air-a`, `urban-air-b`).
- One K3s server/control-plane that also runs workloads (node A), plus one agent (node B),
  K3s `v1.34.13+k3s1`, Traefik and the service load balancer disabled.
- Same region, one VNet (`10.0.0.0/16`) and subnet (`10.0.0.0/24`); static private
  addresses `10.0.0.4` (A) and `10.0.0.5` (B); one Standard static public IP each.
  The NSG allows SSH (22) only from the operator's address and every intra-VNet packet;
  all other inbound traffic is denied, so Kubernetes, Kafka, MongoDB and HDFS are
  reachable only inside the VNet or through an SSH tunnel (`deploy/azure/tunnel.sh`).
- Per VM: 64-GiB Standard SSD (E6) OS disk, not ephemeral, and a 128-GiB Standard SSD (E10)
  managed data disk at LUN 0, host caching None, kept when the VM is deleted, mounted at
  `/data` by UUID with `nofail`. While the disk is not mounted `/data` is immutable, so
  nothing can silently fill the OS disk.
- A daily auto-shutdown (deallocate) at `AUTO_SHUTDOWN_TIME` is the safety net; the
  procedure is `deploy/azure/stop.sh`.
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
| `spark-history.yaml`, `spark-ui.yaml` | Spark History Server (event logs in HDFS) and Services for the speed job's and the archiver's driver UI (port 4040) |
| `jobs/batch`, `jobs/archive-experiment` | On-demand Jobs, applied separately; other phases add `jobs/speed-experiment`, `jobs/spark-demos`, `jobs/ml`, `jobs/bench`, `jobs/graph` |
| `monitoring/` | **Optional** Prometheus, Grafana, exporters; never part of `apply -k deploy/k3s` |
| `overlays/single-node/` | One-node rehearsal ([local rehearsal](../deploy/local/README.md)); not for Azure |
| `secrets/*.env.example` | Secret templates; real values stay outside the repository |
| `scripts/preflight.sh` | Read-only checks before applying |
| `scripts/check-health.sh`, `collect-evidence.sh`, `run-job.sh` | Session health check, evidence snapshot, run one job directory ([below](#session-checklist-and-evidence)) |

Outside `deploy/k3s`: `deploy/azure/` creates, starts, stops and destroys the VMs,
`deploy/vm/` prepares each VM and builds the images, `deploy/docker/` holds the Spark
Dockerfiles (including the test image) and `deploy/local/` the single-node rehearsal.
[Operations](#operations) below has the install, start and stop commands.

### Spark submission method

The driver pod runs the existing `python -m <module>` command in **client mode**
with `SPARK_MASTER=k8s://https://kubernetes.default.svc:443`. Spark then creates two
executor pods through the namespaced `spark-driver` role. No operator and no change
to the job code is needed, and executors are removed with their driver pod.
`config/spark-cluster.conf` sets two executors of 1 CPU and 3 GiB;
`config/executor-template.yaml` refuses to schedule both on one node.

The archiver deliberately uses local mode in one small pod, so it keeps archiving
while the speed job is paused. It is not part of the distribution demonstration.

`deploy/docker/Dockerfile.spark-k8s` adds the Kafka connector jars, the GraphFrames jar, an
executor entrypoint and a pod init process to the base Spark image. The base
(`Dockerfile.spark`) pins pyspark 3.5.8, numpy 1.26.4, pandas 2.2.3 and pyarrow 17.0.0 and
downloads the GraphFrames `0.8.3-spark3.5-s_2.12` jar from `repos.spark-packages.org` at build
time (checksum verified). The jar is on Spark's static classpath **and** on `PYTHONPATH`, so
`from graphframes import GraphFrame` works on drivers and executors without `--packages`.
Its sources come from an allowlist (`Dockerfile.spark.dockerignore`): `collectors/`,
`database/`, `streaming/` always and `ml/`, `bench/`, `graph/` when they exist, installed with
`.[streaming,ml,bench]` (an extra that does not exist yet is a pip warning, not an error).
`deploy/docker/Dockerfile.spark-test` is the same stack plus PyYAML/FastAPI/httpx for CI and
teammates.

### Observability of Spark

Every Spark application writes compressed, rolling event logs to
`hdfs://hdfs-namenode:8020/urban-air/spark-events` (`spark.eventLog.*` in
`config/spark-cluster.conf` and `spark-local.conf`). The **Spark History Server**
(`spark-history.yaml`, 50 mCPU / 512 MiB request, 768 MiB limit) reads that directory, so
finished batch jobs and the running speed job stay inspectable after their driver pod is gone:
stages, SQL plans, executors per node, streaming batches. While a job runs, its own UI is on
port 4040 (`service/spark-speed-ui`, `service/archiver-ui`). Drivers also serve
`/metrics/prometheus` and `/metrics/executors/prometheus` (`spark.ui.prometheus.enabled`) for the
optional monitoring. Save screenshots of the History Server's executor and SQL pages as
report evidence; `collect-evidence.sh` saves the application list as JSON.

### Image lock

| Image | Version | Source |
| --- | --- | --- |
| `apache/kafka` | 3.9.1, digest-pinned | Docker Hub |
| `mongo` | 8.0.34, digest-pinned | Docker Hub |
| `apache/hadoop` | 3.3.6, digest-pinned; Spark's client is 3.3.4 | Docker Hub |
| `urban-air-quality-spark-k8s:local` | Spark 3.5.8, Java 17, Python 3.11, numpy 1.26.4, pandas 2.2.3, pyarrow 17.0.0, GraphFrames 0.8.3-spark3.5-s_2.12 | Built on node A, imported on both nodes (`deploy/vm/build-images.sh`) |
| Monitoring overlay: `prom/prometheus` v3.5.0, `grafana/grafana` 12.2.0, `danielqsj/kafka-exporter` v1.9.0, `prometheus/node-exporter` v1.9.1, `kube-state-metrics` v2.17.0 | digest-pinned | Pulled from public registries only when the optional overlay is applied |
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
| Spark History Server | 0.05 | 0.5 GiB | 0.75 GiB |
| Remaining headroom | About 1.55 vCPU | About 12.5 GiB | About 4.75 GiB at listed limits |

The optional monitoring overlay adds about 0.23 vCPU, 0.6 GiB of requests and 1.5 GiB of
limits (Prometheus, Grafana, one node-exporter per node, kube-state-metrics, kafka-exporter,
pipeline exporter); `tests/test_deploy.py` prints the exact figures. Apply it only while no
second heavy Spark job is running. K3s itself reserves 0.5 vCPU and 1 GiB per node
(`bootstrap-node.sh`: `system-reserved` and `kube-reserved`), so Kubernetes allocatable is
about 3.5 vCPU and 15 GiB per node.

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

### Access control, backup and fault-tolerance summary

- **Access:** SSH only from `OPERATOR_CIDR` with a key (no passwords); the Kubernetes API,
  Kafka, MongoDB, HDFS and every UI are private and reached through `deploy/azure/tunnel.sh`.
  The kubeconfig is `0600`; `mongo-reader` is a read-only database user used by the API and the
  optional exporter; the Spark driver role cannot read Secrets; Grafana is anonymous
  Viewer-only behind the tunnel.
- **Budget safety:** budget alerts at USD 40/60/70, a daily auto-shutdown that deallocates,
  `stop.sh` that verifies the power state, and a cost log of running hours.
- **Data safety:** `/data` is mounted by UUID with `nofail` and is immutable while unmounted;
  the data disks survive VM deletion; `destroy.sh` needs a flag, a terminal and the typed
  resource-group name.
- **Backups:** NameNode image and MongoDB dump at every stop ([below](#stop-a-session-and-deallocate)),
  raw archive manifests verified by `streaming.archive verify`, evidence copied home.
  HDFS replication 2 protects against one disk, not against deleting the resource group.

## Deployment gate

Before spending: exact quote/quota, authorized resource group/region, tested
images/manifests, volume map, resource requests, private connectivity, backup/
recovery procedure and deallocation procedure must be concrete and reviewable.
No environment-specific region or subscription ID is assumed by this document.

## Operations

**Current local commands** are in [collectors](collectors.md),
[streaming](streaming.md) and [data quality](data-quality.md#running-the-experiments).
The Kubernetes procedures below use the real manifests in `deploy/k3s`, but **have
not been run on a cluster yet**. Correct them during P3.2 and P8.

### Before every session

Record commit/image versions, config hashes, dataset/run IDs, active rule and
generation, last successful checkpoints and previous session cost. Verify access
to secrets without printing them.

Check available disk, expected source/API budget, Kafka earliest/latest offsets,
archive committed ranges and pending dirty keys. If Kafka has expired a needed
range, stop normal recovery and use the archived replay procedure; do not reset
to latest and claim completeness.

### Target operating cadence

| Work | Initial schedule | Constraint |
| --- | --- | --- |
| Collection | Existing configured source schedules while online | Bounded profile and shared quotas |
| Speed | 30-second trigger | Tune against measured lag and batch duration |
| Archive | Up to 60-second commit cycle | Independent progress; never advance across gaps |
| Recent batch | Reconcile recent seven days at the end of a session | Read complete prerequisite revision/context history |
| Full batch | On snapshot/rule change and before final evaluation | Run within the session, not an unattended nightly assumption |
| Forecast inference | Daily, at the end of the `ml-retrain` run (19:00 UTC) | No predictions claimed during unavailable periods |
| Training | Daily `ml-retrain` CronJob: recount, train, keep the better model ([forecasting](forecasting.md#scheduled-retraining)) | Pauses `spark-speed` for about 30-40 minutes |
| Dashboard refresh | About 30 seconds while open | Bounded queries; cancel stale requests |

Initial source-stale threshold is the greater of two hours and three known reporting
intervals. If cadence is unknown, expose source age and unknown freshness policy.
Planned offline hours are visible availability gaps, not source failures or a 24/7
service guarantee. These schedules are targets to implement and measure.

### First-day runbook

The whole path from "no VMs" to "running and safely stopped". Commands starting with
`deploy/azure/` run on **your machine** (they need `az`, `ssh`, `rsync`, `python3`); everything
else runs on **node A** (`deploy/azure/ssh.sh a`) from `~/urban-air`. Nothing below has been
executed yet. Stop at the first surprise, fix the script or this page, and continue.

**1. Create the VMs** (about 15 minutes; billing starts here)

```sh
az login
cp deploy/azure/config.env.example deploy/azure/config.env   # set OPERATOR_CIDR, AZ_LOCATION, NOTIFY_EMAIL
deploy/azure/preflight.sh          # read-only: login, 8 vCPU quota, saved price JSON, budget summary
deploy/azure/create.sh --dry-run   # prints every az command
deploy/azure/create.sh             # shows the estimate, asks, creates; --yes skips the question
deploy/azure/status.sh
```

**2. Bootstrap both nodes** (disk, kernel settings, K3s, Docker on A)

```sh
deploy/azure/sync.sh both
deploy/azure/ssh.sh a 'cd urban-air && deploy/vm/bootstrap-node.sh a'
# The token and A's link key travel through pipes, never through a command line:
deploy/azure/ssh.sh a 'sudo cat /var/lib/rancher/k3s/server/node-token' | deploy/azure/ssh.sh b 'umask 077; cat > ~/node-token'
deploy/azure/ssh.sh a 'cat ~/.ssh/node_link.pub' | deploy/azure/ssh.sh b 'cat > ~/node_link.pub'
deploy/azure/ssh.sh b 'cd urban-air && deploy/vm/bootstrap-node.sh b --token-file ~/node-token --authorize-key-file ~/node_link.pub'
deploy/azure/ssh.sh a 'kubectl get nodes -L urban-air/node'      # two Ready nodes, labels a and b
```

**3. Build and import the images** (on node A, about 20-30 minutes; ~6-8 GiB of Docker disk)

```sh
deploy/azure/ssh.sh a 'cd urban-air && deploy/vm/build-images.sh'
deploy/azure/ssh.sh a 'cd urban-air && deploy/vm/post-boot-check.sh'   # /data, K3s, labels, images, secrets
```

The post-boot check reports the still-missing secrets at this point; that is expected.

**4. Secrets** (on node A; the files never enter Git)

```sh
umask 077 && mkdir -p ~/urban-air-secrets
for name in mongo-admin mongo-app mongo-reader openaq; do cp deploy/k3s/secrets/$name.env.example ~/urban-air-secrets/$name.env; done
# edit each file: strong passwords without URL-special characters; the same ones in the MONGO_URI values
kubectl apply -f deploy/k3s/namespace.yaml
for name in mongo-admin mongo-app mongo-reader openaq; do
  kubectl -n urban-air create secret generic "$name" --from-env-file="$HOME/urban-air-secrets/$name.env"
done
```

**5. First install** (see [First install](#first-install) for the reasons)

```sh
kubectl -n urban-air create configmap hdfs-bootstrap --from-literal=HDFS_ALLOW_FORMAT=true
deploy/k3s/scripts/preflight.sh && kubectl apply -k deploy/k3s
kubectl -n urban-air wait --for=condition=complete job/init-topics job/init-hdfs job/init-schema --timeout=15m
kubectl -n urban-air delete configmap hdfs-bootstrap
kubectl -n urban-air get pods -o wide            # speed job and archiver may restart until init-hdfs has created spark-events
deploy/k3s/scripts/check-health.sh               # expect HEALTHY (archive/speed "nothing yet" warnings are normal)
```

**6. Start the collector** (only one crawler may exist anywhere)

```sh
kubectl -n urban-air scale deployment/collector --replicas=1
kubectl -n urban-air logs deployment/collector --tail=20
```

**7. Speed layer and archive**: both start with the install. Confirm executors on **both**
nodes and a growing archive:

```sh
kubectl -n urban-air get pods -l spark-role=executor -o wide
kubectl -n urban-air exec deployment/archiver -- sh -c 'python -m streaming.archive verify --root "$ARCHIVE_ROOT" --dataset live'
deploy/azure/tunnel.sh        # on your machine; then http://localhost:4040 (speed UI) and :18080 (History Server)
```

**8. Batch job** (edit `GENERATION` in `deploy/k3s/jobs/batch/kustomization.yaml` first)

```sh
deploy/k3s/scripts/run-job.sh batch --pause-speed --timeout 60m
```

**9. Experiment replay and speed experiment.** Replay the frozen normal/noisy inputs as in the
[quality runbook](data-quality.md#running-the-experiments), archive the experiment topics, then
run the speed experiment. Parameters live in each job's `kustomization.yaml`:

```sh
deploy/k3s/scripts/run-job.sh archive-experiment
deploy/k3s/scripts/run-job.sh speed-experiment --pause-speed
```

**10. ML, demos, benchmarks, graph** (one heavy Spark job at a time; the script pauses the
speed job and always resumes it):

```sh
deploy/k3s/scripts/run-job.sh ml --pause-speed --timeout 90m
deploy/k3s/scripts/run-job.sh spark-demos --pause-speed
deploy/k3s/scripts/run-job.sh bench --pause-speed --timeout 120m
deploy/k3s/scripts/run-job.sh graph --pause-speed
```

**11. Monitoring and evidence** (optional monitoring while no heavy job runs)

```sh
kubectl apply -k deploy/k3s/monitoring        # Prometheus + Grafana; remove with delete -k when done
deploy/azure/tunnel.sh --monitoring            # on your machine: Grafana http://localhost:3000
deploy/k3s/scripts/collect-evidence.sh --label midday
# copy the evidence to your machine (it is ignored by Git):
deploy/azure/ssh.sh a 'tar -C urban-air -cz data/outputs/evidence' > "evidence-$(date +%F).tgz"
```

**12. Stop** ([details](#stop-a-session-and-deallocate)): final `check-health.sh` and
`collect-evidence.sh`, scale down, back up, copy the evidence home, then on your machine
`deploy/azure/stop.sh` (deallocates and verifies; never just shut the guest down).

**13. Every later session**: `deploy/azure/start.sh`, wait about two minutes,
`deploy/azure/ssh.sh a 'cd urban-air && deploy/vm/post-boot-check.sh'`, then
[Start a session](#start-a-session).

### First install

Run from the repository root with `kubectl` pointing at the cluster. `NODE_A` is the
K3s server, `NODE_B` the agent.

```sh
# 1. Volume directories and node labels: created by deploy/vm/bootstrap-node.sh on each VM.
# 2. Images: built and imported on both nodes by deploy/vm/build-images.sh.
# 3. Namespace and secrets
for name in mongo-admin mongo-app mongo-reader openaq; do
  # Filled-in copies of deploy/k3s/secrets/*.env.example, kept outside the repository.
  # Use passwords without characters that need escaping in a URL.
  kubectl -n urban-air create secret generic "$name" --from-env-file="$HOME/urban-air-secrets/$name.env"
done

# 4. Allow formatting the NameNode, this one time
kubectl -n urban-air create configmap hdfs-bootstrap --from-literal=HDFS_ALLOW_FORMAT=true

deploy/k3s/scripts/preflight.sh && kubectl apply -k deploy/k3s
kubectl -n urban-air wait --for=condition=complete job/init-topics job/init-hdfs job/init-schema --timeout=15m
kubectl -n urban-air delete configmap hdfs-bootstrap
```

Without step 4 the NameNode refuses to start on an empty directory. That is
deliberate: an unmounted data disk looks exactly like a first install.

The collector starts with zero replicas because only one crawler may run anywhere.
After stopping all others: `kubectl -n urban-air scale deployment/collector --replicas=1`.

### Start a session

1. `deploy/azure/start.sh` starts the K3s server VM, then the agent. On node A run
   `deploy/vm/post-boot-check.sh`: it confirms the data disks are mounted and not empty,
   K3s is healthy, both nodes carry their labels and calls the cluster preflight.
2. `deploy/k3s/scripts/preflight.sh` (already part of the previous step)
3. Start data services and wait for them:

   ```sh
   kubectl -n urban-air scale statefulset/kafka statefulset/mongodb statefulset/hdfs-namenode --replicas=1
   kubectl -n urban-air scale statefulset/hdfs-datanode --replicas=2
   for name in kafka mongodb hdfs-namenode hdfs-datanode; do
     kubectl -n urban-air rollout status "statefulset/$name" --timeout=5m
   done
   kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfsadmin -report
   ```

4. Rerun the idempotent init Jobs and start the applications on their original
   checkpoints:

   ```sh
   kubectl -n urban-air delete job -l app.kubernetes.io/component=init --ignore-not-found
   kubectl apply -k deploy/k3s
   kubectl -n urban-air wait --for=condition=complete job/init-topics job/init-hdfs job/init-schema --timeout=15m
   ```

5. Scale the collector to 1 if it is the only one. Open the dashboard with
   `kubectl -n urban-air port-forward service/dashboard 8080:8080`.
6. Save evidence with `deploy/k3s/scripts/collect-evidence.sh --label start` (nodes, pods,
   executor placement, Kafka offsets, archive frontier, lag, HDFS health, disk use) and run
   `deploy/k3s/scripts/check-health.sh`.

Never format the NameNode on each startup. Never discard a checkpoint merely
because a job is slow. Keep live and experiment namespaces explicit in commands.

### Stop a session and deallocate

0. `deploy/k3s/scripts/check-health.sh` and `deploy/k3s/scripts/collect-evidence.sh --label end`.
1. `kubectl -n urban-air scale deployment/collector --replicas=0` and stop replays.
2. Wait for the archiver and speed job to catch up, then record the frontier with
   the archive commands below.
3. `kubectl -n urban-air scale deployment/spark-speed deployment/archiver deployment/api deployment/dashboard --replicas=0`
4. Back up the NameNode and MongoDB metadata. The NameNode has no secondary, so
   this also merges its edit log:

   ```sh
   kubectl -n urban-air exec hdfs-namenode-0 -- bash -c \
     'hdfs dfsadmin -safemode enter && hdfs dfsadmin -saveNamespace && rm -rf /tmp/image && mkdir /tmp/image && hdfs dfsadmin -fetchImage /tmp/image'
   kubectl -n urban-air cp hdfs-namenode-0:/tmp/image ./namenode-image
   kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfsadmin -safemode leave
   kubectl -n urban-air exec mongodb-0 -- sh -c \
     'mongodump -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --gzip --archive' > mongo.archive.gz
   ```

5. `kubectl -n urban-air scale statefulset --all --replicas=0` and wait for the pods to go.
6. Copy the evidence directory and the two backups off the VMs (`rsync` or `scp` through
   `deploy/azure/ssh.sh`), then on your machine run `deploy/azure/stop.sh`. It deallocates
   both VMs, verifies `PowerState/deallocated` and appends the times to
   `data/outputs/azure/cost-log.csv`. A guest shutdown alone keeps billing.

Volumes are retained. Deleting them is a separate, reviewed cleanup action.

### Batch rebuild on the cluster

Run one two-executor workload at a time:

```sh
# edit deploy/k3s/jobs/batch/kustomization.yaml: GENERATION, RULE_VERSION, scope
deploy/k3s/scripts/run-job.sh batch --pause-speed --timeout 60m
```

`run-job.sh` scales the speed job to 0 (and waits for its executors to go), deletes the
previous Job, applies the kustomization, waits, prints the logs and **always** scales the
speed job back, even after a failure. The same script runs every other job directory.

### Raw archive

`streaming.archive` keeps every Kafka record byte for byte. Layout and guarantees are
described at the top of the module; the rules come from
[batch/serving](batch-serving.md).

```sh
python -m streaming.archive run    --root ROOT --dataset live
python -m streaming.archive run    --root ROOT --dataset experiment --run-id RUN --topics quality_replay_noisy --available-now
python -m streaming.archive verify --root ROOT --dataset live          # exit 5 on corruption
python -m streaming.archive cutoff --root ROOT --dataset live --output cutoff.json
```

On the cluster, use the running archiver pod for verification:

```sh
kubectl -n urban-air exec deployment/archiver -- sh -c \
  'python -m streaming.archive verify --root "$ARCHIVE_ROOT" --dataset live'
```

`ROOT` is a local path or `hdfs://hdfs-namenode:8020/urban-air`. Only `run` and
HDFS roots need Spark.

| Symptom | Meaning | Action |
| --- | --- | --- |
| Exit 3, `need offset N, Kafka gave M` (or Spark's "data may have been lost") | Kafka no longer has the next record | Nothing was skipped. Try to recover the range. If it is truly lost, restart with `--gap-epoch TOPIC=<label>`: the loss stays visible as a second offset range. Keep that flag on later restarts |
| Exit 4, `another writer committed` | A second archiver is running | Keep one. The fenced one has changed nothing |
| Exit 5, checksum or chain error | Committed data was damaged | Restore the file from its HDFS replica or backup; `cutoff` refuses until then |
| `orphan_files` in `verify` | A crash between rename and commit | Harmless and ignored by readers; delete only after a retention review |
| Lost Spark checkpoint | — | Just restart: it resumes from the last manifest |

One experiment namespace archives its topic's complete offset range, so it can hold
other runs' records too. Consumers must still select by the run ID in the wrapper.

### Integration test

Opt-in, isolated and self-cleaning: it creates `itest-<random>` topics and one random
directory, and removes both. Without the variables it skips and says why.

```sh
docker network create urban-air-itest
docker run -d --rm --name itest-kafka --network urban-air-itest --memory 700m \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:29092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://itest-kafka:29092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_HEAP_OPTS="-Xms128m -Xmx384m" apache/kafka:3.9.1
docker run --rm --network urban-air-itest --memory 1600m -v "$PWD":/src:ro -w /src -e PYTHONPATH=/src \
  -e URBAN_AIR_INTEGRATION=1 -e URBAN_AIR_KAFKA=itest-kafka:29092 -e URBAN_AIR_SPARK_TESTS=1 \
  urban-air-quality-spark-k8s:local python -m unittest tests.test_integration_archive tests.test_archive -v
docker stop itest-kafka && docker network rm urban-air-itest
```

Add `-e URBAN_AIR_HDFS=hdfs://HOST:8020/integration-tests` to archive into HDFS.
Wait for Kafka to log `Kafka Server started` before the second command.

### Recovery matrix

| Failure | Recovery | Evidence |
| --- | --- | --- |
| Collector dies before staging completes | Recover captured response with original provenance | Stable outbox IDs, no skipped page |
| Kafka ACK succeeds before outbox update | Republish; downstream deduplicates | Extra receipt, unchanged logical fact |
| Spark dies after partial Mongo writes | Restart same checkpoint and retry idempotently | No duplicate mean/count; corrections retained |
| Rejection write fails | Fail batch and retry | Raw invalid input eventually retained |
| Archiver dies before commit | Ignore incomplete/orphan files; replay needed offsets | Complete contiguous committed ranges |
| Batch dies during build | Keep old active generation | No partial generation visible |
| Batch pointer CAS loses | Revalidate against current pointer | One valid published generation |
| Key changes during recompute | Keep dirty; discard stale publication and retry | No old value revival |
| DataNode unavailable | Restore node/storage; inspect block health | Replication restored, checksums match |
| NameNode/Mongo/control-plane node lost | Restore verified backups and reconcile raw archive | Measured recovery window and disclosed loss |
| Kafka retention gap | Replay archived range into explicit recovery namespace | Original coordinates/provenance retained |
| Cost forecast exceeds ceiling | Stop/deallocate; continue locally | Remaining retained-resource cost recorded |

A two-node cluster cannot guarantee service continuity during node loss. Report
measured RPO/RTO; never substitute HDFS replication for a full recovery test.

### Rule upgrade and quarantine replay — target

Freeze candidate raw inputs and legitimate catalog context. Create a new rule
namespace/checkpoint/generation, reprocess, and compare outputs with the old rule.
Keep quarantine reasons and raw references inspectable. Promote only validated
results; do not mutate historical decisions or allow a new rule to read fault labels.

### Monitoring minimum

Track source age, collector backlog/oldest due job, API deferrals, outbox pending
count, Kafka lag, archive lag/committed gaps, Spark duration/retries, dirty-key age,
coverage, rejection/quarantine reasons, HDFS health, node memory/disk and daily cost.

Unknown coverage and idle/no-input periods are explicit states. A fast empty
microbatch does not prove fresh source data.

### Monitoring setup (what exists)

| Need | Tool | Where |
| --- | --- | --- |
| Node and pod CPU/memory | K3s metrics-server: `kubectl top nodes`, `kubectl top pods -A` | built into K3s; saved by `collect-evidence.sh` |
| Spark stages, SQL plans, executor placement | Spark UI (4040) and History Server (18080) | `spark-ui.yaml`, `spark-history.yaml`, `tunnel.sh` |
| Pod readiness, archive lag, disk, dirty keys, lag growth | `check-health.sh` (exit code 1 on a problem) | `deploy/k3s/scripts` |
| Kafka offsets, consumer groups, HDFS health, archive verify, MongoDB counts | `collect-evidence.sh` | `data/outputs/evidence/<date>/<time>/` |
| Dashboards over time (optional) | Prometheus + Grafana, 3 days of data | `deploy/k3s/monitoring` |
| Money | Azure budget alerts, `status.sh`, cost log | `deploy/azure` |

Consumer-group lag needs care: Structured Streaming and the archiver keep their offsets in
checkpoints and manifests, not in Kafka consumer groups, so `kafka-consumer-groups.sh` is
saved as evidence but shows nothing for them. The real lag is the Kafka log end minus the
speed query's newest committed checkpoint offset, respectively the archiver's newest manifest
(`scripts/offset_lag.py`; the optional exporter computes the same for Grafana).

The Grafana **Serving readiness** panel compares ready and desired replicas for
`api` and `dashboard` in the `urban-air` namespace. A ready count of zero is a
reported Deployment state. A missing series means the metric is absent. If both
Deployments are present but the panel has no samples, check the
`kube-state-metrics` job in Prometheus Targets.

The **Speed job lag** panel reads the live `v2` checkpoint through the pipeline
exporter. When changing the live checkpoint version, keep the exporter's
`SPEED_CHECKPOINT` setting and default path aligned with
`STREAMING_CHECKPOINT_LOCATION`. An empty or uncommitted checkpoint cannot show
lag until the speed job completes a micro-batch.

#### Live PM2.5 station freshness

In Grafana **1. Overview**, open **Live PM2.5 station freshness** below the
pipeline charts. Hover over a marker for the station name, ID and time since
the end of its most recent observed PM2.5 measurement period. Green marks
reports under two hours old, orange marks reports two to six hours old, and
red marks reports at least six hours old.

The exporter reads the live MongoDB database using its existing read-only
credentials. It groups `latest_measurements` by station and joins up to 500
recent report candidates to the `stations` catalog. It emits at most 250
markers with valid GeoJSON coordinates. Stations with no report or no usable
position have no marker. The app's Monitoring map uses a separate API catalog
and also supports experiment runs.

If the panel is empty, check the following expressions in Grafana Explore
with **Prometheus** selected:

| Expression | What to check |
| --- | --- |
| `up{job="pipeline"}` | Prometheus can scrape the pipeline exporter. |
| `urban_air_exporter_source_up{job="pipeline",source="mongo"}` | The exporter's MongoDB reads completed. |
| `urban_air_exporter_source_up{job="pipeline",source="station_map"}` | The station join completed. An absent series can mean the live collections have yet to be created. |
| `urban_air_station_pm25_latest_timestamp_seconds{job="pipeline"}` | At least one live PM2.5 report joined to a station with valid coordinates. |

The map query has a separate timeout. A station-map timeout omits its markers
while the exporter continues publishing its other MongoDB metrics. After
updating an existing monitoring overlay, apply it and restart the optional
exporter so it loads the new ConfigMap script:

```bash
kubectl apply -k deploy/k3s/monitoring
kubectl rollout restart deployment/pipeline-exporter -n urban-air
kubectl rollout status deployment/pipeline-exporter -n urban-air
```

### Session checklist and evidence

At the start, every 30-60 minutes and before stopping:

1. `deploy/k3s/scripts/check-health.sh` - non-zero exit means act now: a pod not ready, the
   archiver more than 50,000 records behind, a data disk above 75 %, lag growing between two runs,
   more than 1,000 dirty keys. Thresholds are environment variables (`ARCHIVE_LAG_MAX`,
   `DISK_MAX_PCT`, `DIRTY_MAX`, `LAG_GROWTH_MIN`). Warnings: speed lag, stale `speed_batches`,
   restarts.
2. `deploy/k3s/scripts/collect-evidence.sh --label <moment>`; each snapshot has an `INDEX.md`
   with commit, times and a SHA-256 per file.
3. `deploy/azure/status.sh` for power state and logged hours; compare the estimate with the
   Azure cost analysis page once a day.
4. Screenshots: History Server (executors on both nodes, a SQL plan), Grafana dashboard.

Evidence directories are ignored by Git; copy them off the VMs before every stop and
index them in the report.

### Evidence and backups

Use ignored `data/outputs/evidence/<phase>/<run-id>/` for generated logs/reports.
Each artifact records commit, versions, command, timestamps, dataset/config hashes,
hardware, result, limitations and artifact hash. Keep a sanitized index with the
release and export large artifacts to approved team storage.

Before final teardown, verify a restore/readback of essential raw snapshots,
catalog/mappings, manifests, model artifacts and reports. Retention charges
continue after deallocation; decide how long to keep disks and IPs.

### Release reproducibility checklist

A teammate should be able to install dependencies, run unit tests, build images,
initialize a clean deployment, import the frozen sample, reproduce normal/noisy
runs, observe a correction and batch publication, query forecasts, recover a
stopped job and shut down within the operating schedule.

Record missing commands as pending implementation. Do not add fictional
`make deploy` or similar commands to the README before they exist.
