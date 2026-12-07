# Operations and recovery

**Current local commands** are in [collectors](collectors.md),
[streaming](streaming.md) and [quality handoff](quality-handoff.md).
The Kubernetes procedures below use the real manifests in `deploy/k3s`, but **have
not been run on a cluster yet**. Correct them during P3.2 and P8.

## Before every session

Record commit/image versions, config hashes, dataset/run IDs, active rule and
generation, last successful checkpoints and previous session cost. Verify access
to secrets without printing them.

Check available disk, expected source/API budget, Kafka earliest/latest offsets,
archive committed ranges and pending dirty keys. If Kafka has expired a needed
range, stop normal recovery and use the archived replay procedure; do not reset
to latest and claim completeness.

## Target operating cadence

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

## First install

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

## Start a session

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

## Stop a session and deallocate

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

## Batch rebuild on the cluster

Run one two-executor workload at a time:

```sh
kubectl -n urban-air scale deployment/spark-speed --replicas=0
# edit deploy/k3s/jobs/batch/kustomization.yaml: GENERATION, RULE_VERSION, scope
kubectl -n urban-air delete job quality-batch --ignore-not-found
kubectl apply -k deploy/k3s/jobs/batch
kubectl -n urban-air wait --for=condition=complete job/quality-batch --timeout=60m
kubectl -n urban-air scale deployment/spark-speed --replicas=1
```

## Raw archive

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

## Integration test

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

## Recovery matrix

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

## Rule upgrade and quarantine replay — target

Freeze candidate raw inputs and legitimate catalog context. Create a new rule
namespace/checkpoint/generation, reprocess, and compare outputs with the old rule.
Keep quarantine reasons and raw references inspectable. Promote only validated
results; do not mutate historical decisions or allow a new rule to read fault labels.

## Monitoring minimum

Track source age, collector backlog/oldest due job, API deferrals, outbox pending
count, Kafka lag, archive lag/committed gaps, Spark duration/retries, dirty-key age,
coverage, rejection/quarantine reasons, HDFS health, node memory/disk and daily cost.

Unknown coverage and idle/no-input periods are explicit states. A fast empty
microbatch does not prove fresh source data.

## Evidence and backups

Use ignored `data/outputs/evidence/<phase>/<run-id>/` for generated logs/reports.
Each artifact records commit, versions, command, timestamps, dataset/config hashes,
hardware, result, limitations and artifact hash. Keep a sanitized index with the
release and export large artifacts to approved team storage.

Before final teardown, verify a restore/readback of essential raw snapshots,
catalog/mappings, manifests, model artifacts and reports. Retention charges
continue after deallocation; decide how long to keep disks and IPs.

## Release reproducibility checklist

A teammate should be able to install dependencies, run unit tests, build images,
initialize a clean deployment, import the frozen sample, reproduce normal/noisy
runs, observe a correction and batch publication, query forecasts, recover a
stopped job and shut down within the operating schedule.

Record missing commands as pending implementation. Do not add fictional
`make deploy` or similar commands to the README before they exist.
