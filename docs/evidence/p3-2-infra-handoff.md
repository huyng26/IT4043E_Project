# P3.2 infrastructure handoff (Worker 5)

Branch `huyng26/p3-2-infra`, based on `docs/consolidate-and-requirements`. Nothing was committed.
**Nothing here has run against Azure, Docker, Kubernetes or Spark.** The development machine
may not process data (rule change during this task), so the only checks run on the final tree
were `bash -n` on every script and `python3 -m py_compile` on every Python file. See
[Tests](#tests-not-run-and-how-to-run-them) for what ran earlier and what is still open.

## Files

| Area | Files |
| --- | --- |
| Azure (`deploy/azure/`, new) | `config.env.example`, `lib.sh`, `preflight.sh`, `create.sh`, `start.sh`, `stop.sh`, `status.sh`, `ssh.sh`, `sync.sh`, `tunnel.sh`, `destroy.sh` |
| VM (`deploy/vm/`, new) | `bootstrap-node.sh`, `build-images.sh`, `post-boot-check.sh` |
| Images | `Dockerfile.spark` (changed), `Dockerfile.spark.dockerignore` (new allowlist), `deploy/docker/Dockerfile.spark-k8s` (changed), `deploy/docker/Dockerfile.spark-test` (new) |
| Spark config | `deploy/k3s/config/spark-cluster.conf`, `spark-local.conf` (event logs, Prometheus servlet), `init-hdfs.sh` (frozen HDFS layout) |
| K3s manifests | `spark-history.yaml`, `spark-ui.yaml` (new, in `kustomization.yaml`); `secrets/grafana-admin.env.example` |
| Scripts (`deploy/k3s/scripts/`) | `collect-evidence.sh`, `check-health.sh`, `run-job.sh`, `cluster-lib.sh`, `offset_lag.py` (new) |
| Monitoring (optional, `deploy/k3s/monitoring/`) | `kustomization.yaml`, `rbac.yaml`, `prometheus.yaml`, `prometheus.yml`, `grafana.yaml`, `datasource.yaml`, `dashboards.yaml`, `urban-air.json`, `exporters.yaml`, `pipeline_exporter.py` |
| One-node rehearsal | `deploy/k3s/overlays/single-node/*`, `deploy/local/README.md`, `deploy/local/k3d-config.yaml` |
| Tests | `tests/test_deploy.py` (changed, extended), `tests/test_azure_scripts.py` (new) |
| Docs | `docs/deployment.md` (topology, observability, image lock, envelope, first-day runbook, session checklist, monitoring setup, access/backup summary), this file, `.gitignore` (two lines appended at the end) |

## Design decisions worth knowing

- **Lag is not in Kafka consumer groups.** Structured Streaming and the archiver keep offsets in
  checkpoints/manifests. `check-health.sh`, `collect-evidence.sh` and the optional exporter compute
  lag as Kafka log end (`kafka-get-offsets.sh`) minus the newest *committed* speed checkpoint
  (`checkpoints/speed/live/live/v1/{commits,offsets}`, path read from the `spark-speed`
  Deployment's `STREAMING_CHECKPOINT_LOCATION`) or the newest archive manifest `cutoff`. The consumer
  group listing is still saved, as the course asks, and will normally be empty.
- **History Server** runs `spark-class ...HistoryServer` inside the spark-k8s image (the pip
  distribution has no `sbin`), 50 mCPU / 512 MiB request, 768 MiB limit. The envelope tests pass with it
  (run once, before the rule change).
- **Event-log directory must exist**: `init-hdfs.sh` creates it, but the speed job and archiver can start
  before that Job finishes and will restart until it does (documented in the runbook).
- **K3s reserves 0.5 vCPU / 1 GiB** per node through kubelet `system-reserved`/`kube-reserved`.
- **`/data` safety:** immutable mount point while unmounted, format only when `wipefs` finds no signature,
  fstab by UUID with `nofail`.
- **Token and key transfer** between nodes use pipes and files; node A gets a node-link SSH key so image
  import (`docker save | ssh B sudo k3s ctr -n k8s.io images import -`) stays inside the VNet.
- **Monitoring is separate** and applies only on request. node-exporter is the single hostPath/hostNetwork
  workload in the repository; the permanent stack's "nothing exposed" tests do not cover `monitoring/`
  and `overlays/`, which have their own tests. Prometheus data is an emptyDir (3 days, 1 GB).

## Course requirement rows

| Row in `docs/course-requirements.md` | How it is now satisfied | Evidence the cluster run produces |
| --- | --- | --- |
| Deployment (Kubernetes/cloud) | `deploy/azure/*`, `deploy/vm/bootstrap-node.sh` (K3s `v1.34.13+k3s1`, server + agent), `build-images.sh`, runbook in `docs/deployment.md#first-day-runbook` | `collect-evidence.sh` -> `nodes-pods.txt`, `executors.txt` (executors on both nodes), `versions.txt`; `status.sh` output; saved price JSON `data/outputs/azure/prices-*.json` |
| Distributed storage (HDFS run readiness) | `init-hdfs.sh` (all frozen directories), `hdfs-namenode`/two DataNodes, `hdfs.yaml` unchanged, evidence of `dfsadmin -report` and `fsck`, archive `verify` | `hdfs-report.txt`, `hdfs-fsck.txt`, `archive-verify.json`, `archive-latest-manifest.json`, `disk.txt` |
| Deployment strategy and monitoring setup | `docs/deployment.md` (topology, runbook, monitoring table), `check-health.sh`, `collect-evidence.sh`, History Server, optional Prometheus/Grafana | `lag.json`, `top-nodes.txt`, `top-pods.txt`, `spark-history-apps.json`, `INDEX.md` hashes, Grafana and History Server screenshots |
| Environment-specific configuration | `deploy/azure/config.env.example`, `deploy/k3s/config/*`, `overlays/single-node` (differences checked by a test), secret templates | the filled `config.env` is local only; hashes in `versions.txt` |
| Monitoring & Debugging (lesson) | History Server for stages/plans/executors, `kubectl top`, Grafana, `check-health.sh` exit codes; the lag-in-checkpoints finding above is a ready lesson | evidence index per snapshot |
| Scaling (lesson) | Capacity table with History Server and monitoring numbers, K3s reserve, `run-job.sh --pause-speed` (one heavy job at a time), single-node overlay | `executors.txt`, Spark UI executor pages, cost log |
| Security & Governance (lesson) | NSG (SSH only from operator, VNet-internal rest), key-only SSH, secrets not in Git (tests), read-only `mongo-reader`, no Secret access for Spark roles, tunnel instead of public exposure | `status.sh`, NSG rules from `create.sh`, tests |
| Fault Tolerance (lesson) | NameNode image + Mongo dump at each stop, immutable unmounted `/data`, retained data disks, deallocation verified, destroy guards, HDFS replication 2 | backups listed in the stop checklist; `stop.sh` verification lines; cost log |

## Exact commands for the first day

The complete sequence with explanations is `docs/deployment.md#first-day-runbook`. Short form:

```sh
az login && cp deploy/azure/config.env.example deploy/azure/config.env   # edit OPERATOR_CIDR, AZ_LOCATION, NOTIFY_EMAIL
deploy/azure/preflight.sh && deploy/azure/create.sh --dry-run && deploy/azure/create.sh
deploy/azure/sync.sh both
deploy/azure/ssh.sh a 'cd urban-air && deploy/vm/bootstrap-node.sh a'
deploy/azure/ssh.sh a 'sudo cat /var/lib/rancher/k3s/server/node-token' | deploy/azure/ssh.sh b 'umask 077; cat > ~/node-token'
deploy/azure/ssh.sh a 'cat ~/.ssh/node_link.pub' | deploy/azure/ssh.sh b 'cat > ~/node_link.pub'
deploy/azure/ssh.sh b 'cd urban-air && deploy/vm/bootstrap-node.sh b --token-file ~/node-token --authorize-key-file ~/node_link.pub'
deploy/azure/ssh.sh a 'cd urban-air && deploy/vm/build-images.sh'
# on node A: secrets (runbook step 4), then
kubectl -n urban-air create configmap hdfs-bootstrap --from-literal=HDFS_ALLOW_FORMAT=true
deploy/k3s/scripts/preflight.sh && kubectl apply -k deploy/k3s
kubectl -n urban-air wait --for=condition=complete job/init-topics job/init-hdfs job/init-schema --timeout=15m
kubectl -n urban-air delete configmap hdfs-bootstrap
kubectl -n urban-air scale deployment/collector --replicas=1
deploy/k3s/scripts/run-job.sh batch --pause-speed            # after setting GENERATION
deploy/k3s/scripts/run-job.sh archive-experiment             # then speed-experiment, ml, spark-demos, bench, graph
deploy/k3s/scripts/check-health.sh && deploy/k3s/scripts/collect-evidence.sh --label end
deploy/azure/stop.sh                                         # from your machine, after backups and evidence copy
```

## Tests (not run, and how to run them)

**Ran earlier in this task, before the "no data on this machine" rule**, on the host with the
standard library plus PyYAML: `python3 -m unittest tests.test_deploy` -> 50 tests, OK (this was
the file with the new History Server envelope, monitoring, overlay, image and script tests), and
`shellcheck -x --severity=warning` on every script in `deploy/azure`, `deploy/vm` and
`deploy/k3s/scripts`: clean. Small edits followed (`id -un` in two scripts, one test fix in
`test_azure_scripts.py`, docs). **Those edits were not re-tested.**

**Never run:** `tests/test_azure_scripts.py` (written after the last test run; its assertions were
reviewed by reading only), the host full suite `python3 -m unittest discover -s tests`, any Spark
test, any image build, `hadolint`, `kubectl kustomize` of `deploy/k3s`, `monitoring/` and
`overlays/single-node`.

**Final checks that did run:** `bash -n` on all 22 shell scripts, `py_compile` on `offset_lag.py`,
`pipeline_exporter.py`, `tests/test_deploy.py`, `tests/test_azure_scripts.py`: all passed.

Commands to run on node A or any machine with the repository (`sudo apt-get install -y python3-yaml shellcheck`):

```sh
python3 -m unittest tests.test_deploy tests.test_azure_scripts -v     # needs PyYAML for the manifest classes, shellcheck for one test; both skip cleanly
python3 -m unittest discover -s tests                                 # full no-extras suite
# Spark/graph/API suites inside the images (after build-images.sh):
docker run --rm --memory 1800m -v "$PWD":/src:ro -w /src -e PYTHONPATH=/src:/src/tests -e URBAN_AIR_SPARK_TESTS=1 \
  urban-air-quality-spark-k8s:local python -m unittest discover -s tests
# or build the test image: docker build -f deploy/docker/Dockerfile.spark-test -t urban-air-quality-spark-test:local deploy/docker
# Render and server-side validate the manifests (kubectl on node A):
kubectl kustomize deploy/k3s > /dev/null && kubectl kustomize deploy/k3s/monitoring > /dev/null && kubectl kustomize deploy/k3s/overlays/single-node > /dev/null
kubectl apply -k deploy/k3s --dry-run=server
# Dockerfile lint: docker run --rm -i hadolint/hadolint < Dockerfile.spark
```

## Known limitations and things most likely to need a fix on first contact

- Every script and manifest is unexecuted. Likely first-contact issues: `az` flag spellings on the installed
  CLI version (`az vm disk attach --delete-option`, `az vm auto-shutdown`, the budget `az rest` call and its
  API version), `docker-buildx` availability on Ubuntu 24.04, `k3s ctr -n k8s.io images import -`, whether
  `/opt/spark/bin/spark-class` exists in the pip layout (History Server), the Grafana plugin-preinstall flag,
  kustomize `merge` of the three ConfigMaps and the JSON patches in the single-node overlay.
- `COPY . ./` with the allowlist depends on BuildKit honouring `Dockerfile.spark.dockerignore` (the API image
  already relies on the same mechanism). With the legacy builder the whole repository would be copied.
- Spark metric names on the Grafana "Spark" panels follow Spark 3.5's executor Prometheus endpoint and were not
  seen live; the exporter and dashboard expressions are untested against real data.
- Grafana/Prometheus data is not persistent. The budget API call needs `NOTIFY_EMAIL`; without it the script
  prints the portal steps. Budget alerts lag usage.
- `check-health.sh` growth detection compares two runs (state in `/tmp`); the first run cannot flag growth.
  "Speed lag" depends on the speed job keeping its checkpoint path in `STREAMING_CHECKPOINT_LOCATION`.
- node B's disk check uses `hdfs-datanode-1`, so it needs the DataNodes to be up.
- Docker on node A adds ~6-8 GiB of OS-disk use; `build-images.sh --prune` clears the build cache.
- The offset parsing exists twice (`offset_lag.py`, `pipeline_exporter.py`) because a ConfigMap cannot include
  files outside its kustomization; a test asserts they agree.
- Not covered by this task: a real restore test of the NameNode/Mongo backups, and the 14-day cost forecast
  with real meters (`preflight.sh` saves the price rows; revise `docs/deployment.md#budget-estimate` after it).

## Requests for Worker 5 (self) and for other workers

Applied: none were received by message. For the other workers' jobs to work with these scripts:

- **W1:** keep the speed checkpoint in the `spark-speed` Deployment env `STREAMING_CHECKPOINT_LOCATION`;
  write `speed_batches` documents with an `ObjectId` `_id` (the age check uses its timestamp); keep Spark
  UI port 4040 and the labels `app.kubernetes.io/name: spark-speed`.
- **W2-W4:** job directories must be named `jobs/speed-experiment`, `jobs/spark-demos`, `jobs/ml`,
  `jobs/bench`, `jobs/graph`, each with `kustomization.yaml` and one or more `Job`s (run by `run-job.sh`).
  Add `ml` and `bench` extras (or leave them out): the image installs `.[streaming,ml,bench]` and only
  warns for a missing one. New top-level packages (`ml/`, `bench/`, `graph/`) are copied automatically; the
  allowlist in `Dockerfile.spark.dockerignore` needs another line for any other name.
- Anyone adding a Spark job pod: set the label `app.kubernetes.io/name: <job>` and mount `spark-config` as in
  `jobs/batch/job.yaml`; event logs then appear in the History Server without more work.

## Doc updates for the coordinator

- `docs/current-state.md`: Deployment row -> "Azure scripts, VM bootstrap, Spark History Server, optional
  monitoring, evidence/health scripts and single-node overlay written; none run (no VM, no image build)".
- `docs/course-requirements.md`: Deployment row -> Partial (scripts and runbook exist; needs the cluster run);
  Monitoring setup row -> "Chosen: metrics-server + Spark UI/History Server + `check-health.sh` and
  `collect-evidence.sh`; optional Prometheus/Grafana in `deploy/k3s/monitoring`; evidence pending" and update the
  link to `deployment.md#monitoring-setup-what-exists`; Environment-specific configuration row -> add
  `deploy/azure/config.env.example` and the single-node overlay.
- `docs/implementation-plan.md` P3.2: local rehearsal now possible with `deploy/local/README.md`; P3.7 (monitoring
  headroom) numbers are in `docs/deployment.md#initial-cluster-resource-envelope`.
- `docs/README.md`: add `docs/evidence/p3-2-infra-handoff.md` and `deploy/local/README.md` to the index.
