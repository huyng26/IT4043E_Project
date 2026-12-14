# Deployment and operations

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
| Forecast inference | Hourly while online, after eligible products are ready | No predictions claimed during unavailable periods |
| Training | On a new approved feature/split snapshot | On demand; do not retrain on each replay |
| Dashboard refresh | About 30 seconds while open | Bounded queries; cancel stale requests |

Initial source-stale threshold is the greater of two hours and three known reporting
intervals. If cadence is unknown, expose source age and unknown freshness policy.
Planned offline hours are visible availability gaps, not source failures or a 24/7
service guarantee. These schedules are targets to implement and measure.

### First install

Run from the repository root with `kubectl` pointing at the cluster. `NODE_A` is the
K3s server, `NODE_B` the agent.

```sh
# 1. Volume directories, on each VM after mounting its data disk at /data
sudo mkdir -p /data/urban-air/{kafka,hdfs-namenode,hdfs-datanode}   # node A
sudo mkdir -p /data/urban-air/{mongodb,hdfs-datanode}               # node B

# 2. Images: build once, import on both nodes (repeat the last line per image and node)
docker build -t urban-air-quality-crawler:local .
docker build -f Dockerfile.spark -t urban-air-quality-spark:local .
docker build -f deploy/docker/Dockerfile.spark-k8s -t urban-air-quality-spark-k8s:local deploy/docker
docker save urban-air-quality-spark-k8s:local | ssh NODE_A sudo k3s ctr images import -

# 3. Node labels, namespace and secrets
kubectl label node NODE_A urban-air/node=a
kubectl label node NODE_B urban-air/node=b
kubectl apply -f deploy/k3s/namespace.yaml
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

1. Start the K3s server VM, then the agent. Confirm the data disks are mounted.
2. `deploy/k3s/scripts/preflight.sh`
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
6. Save evidence: `kubectl get nodes,pods -A -o wide`, executor placement
   (`kubectl -n urban-air get pods -l spark-role=executor -o wide`), archive state
   (below) and lag.

Never format the NameNode on each startup. Never discard a checkpoint merely
because a job is slow. Keep live and experiment namespaces explicit in commands.

### Stop a session and deallocate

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
6. Deallocate both VMs, verify that Azure reports them deallocated and record the
   time. A guest shutdown alone keeps billing.

Volumes are retained. Deleting them is a separate, reviewed cleanup action.

### Batch rebuild on the cluster

Run one two-executor workload at a time:

```sh
kubectl -n urban-air scale deployment/spark-speed --replicas=0
# edit deploy/k3s/jobs/batch/kustomization.yaml: GENERATION, RULE_VERSION, scope
kubectl -n urban-air delete job quality-batch --ignore-not-found
kubectl apply -k deploy/k3s/jobs/batch
kubectl -n urban-air wait --for=condition=complete job/quality-batch --timeout=60m
kubectl -n urban-air scale deployment/spark-speed --replicas=1
```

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
