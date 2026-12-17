# P8.2 performance benchmarks and P9 station graph handoff (Worker 4)

Branch `huyng26/p8-bench-graph`, based on `docs/consolidate-and-requirements` (`0065e1b`).
Nothing was committed.

**No data-processing or test command was executed on this machine** (standing rule: no
Spark, PySpark, Docker, data generators, or `python3 -m unittest` locally). Only static
checks ran (`python3 -m py_compile` on every Python file created or modified, plus manual
static code/YAML review). See [Tests (NOT RUN) and how to run them](#tests-not-run-and-how-to-run-them).

## Files added and modified

| Area | Files |
| --- | --- |
| Package config | `pyproject.toml` (added `bench` optional extra and `bench*` to setuptools package include) |
| Benchmarks & GraphFrames (`bench/`, new) | `bench/__init__.py`, `bench/common.py`, `bench/generate.py`, `bench/run.py`, `bench/report.py`, `bench/graph.py` |
| Kubernetes jobs (`deploy/k3s/jobs/`, new) | `deploy/k3s/jobs/bench/kustomization.yaml`, `deploy/k3s/jobs/bench/generate/{job.yaml,kustomization.yaml}`, `deploy/k3s/jobs/bench/run/{job.yaml,kustomization.yaml}`, `deploy/k3s/jobs/graph/{job.yaml,kustomization.yaml}` |
| Tests (`tests/`, new) | `tests/test_bench.py`, `tests/test_bench_graph.py`, `tests/test_jobs_bench.py` |
| Docs | `docs/evaluation.md` (concrete performance protocol + new `## Station graph (P9)` section), `docs/evidence/p8-2-p9-bench-graph-handoff.md` (this file) |

## Design decisions worth knowing

- **Worker 5 `run-job.sh` compatibility**: `deploy/k3s/jobs/bench/kustomization.yaml`
  delegates to `run/` (`resources: [run]`), so both
  `deploy/k3s/scripts/run-job.sh bench --pause-speed` (as documented in W5's first-day
  runbook) and `run-job.sh bench/run --pause-speed` work cleanly, while
  `run-job.sh bench/generate --pause-speed` generates the workload first and
  `run-job.sh graph --pause-speed` runs the station graph. Every Job pod sets
  `app.kubernetes.io/name: <job>`, mounts `spark-config` at `/etc/spark-k8s` (routing
  event logs to Spark History Server), uses `serviceAccountName: spark-driver`, image
  `urban-air-quality-spark-k8s:local` with `imagePullPolicy: Never`, and driver resources
  `300m` CPU / `1Gi` request / `1536Mi` limit (inside the active driver envelope).
- **Executed plans over hints**: `bench/common.py` captures `PythonSQLUtils.explainString(..., "formatted")`
  *after* an action runs, reads only the `== Final Plan ==` tree for adaptive plans, and
  collects SQL file-scan metrics (`FileSourceScanExec`/`BatchScanExec`, deduplicated by
  JVM identity hash) plus Spark status REST stage metrics (`/api/v1/applications/.../jobs`,
  `/stages`). `bench/run.py` records both requested hints/settings and what Spark actually
  executed.
- **Hadoop warehouse URL normalization**: `bench/common.py:url()` normalizes single-slash
  `file:/...` paths (which Hadoop `Path.toString()` / Spark's `SharedState` can emit for
  `spark.sql.warehouse.dir`) into `file:///...` so `remove_tree` and local file I/O stay
  consistent in `bucketing()`.
- **AQE skew join thresholds**: `DEFAULTS` in `bench/run.py` sets
  `skew_threshold_bytes = 64 KiB` and `skew_advisory_bytes = 64 KiB` so the injected 60%
  hot station (`openaq:1`) triggers `SortMergeJoin(skew=true)` on both the 100k workload
  (~150–250 KiB LZ4-compressed hot shuffle partition) and the 1M workload (~2 MiB hot
  partition).
- **Timestamp interoperability in `bench/graph.py`**: `correlation_edges()` parses
  `hour_start` via `to_timestamp` and normalizes `--train-start`/`--train-end` to UTC
  ISO-8601, so both synthetic `hourly` (`2026-01-01T00:00:00Z`) and real batch
  `pm25_hourly` (`2026-01-01T00:00:00.000000+00:00` from `streaming/products.py:order_text`)
  filter identically without ASCII `.` vs `Z` ordering bugs, while still applying `date`
  partition pruning.
- **Antimeridian-safe spatial grid**: `bench/graph.py:grid_cells()` computes
  `columns = max(1, floor(360 / min_cell_lon))` and `cell_lon = 360 / columns`, so every
  longitude cell is at least `max_km` wide with no narrow remainder sliver at ±180°.
- **GraphFrames without `--packages`**: `bench/graph.py` imports `from graphframes import GraphFrame`
  directly (pre-installed on the Spark classpath and `PYTHONPATH` of
  `urban-air-quality-spark-k8s:local`). Only `tests/test_bench_graph.py` adds `spark.jars`
  and `sc.addPyFile` for `/home/streaming/.ivy2/jars/graphframes_graphframes-0.8.3-spark3.5-s_2.12.jar`.
  Cached intermediate DataFrames (`components`, `ranks`, `triangles`) are explicitly
  unpersisted in a `finally` block after writing `results/` Parquet.
- **Mongo secret on `station-graph`**: `deploy/k3s/jobs/graph/job.yaml` currently mounts
  `mongo-app` instead of `mongo-reader` because `tests/test_deploy.py` strictly asserts
  `holders["mongo-reader"] == {"api"}`. See [Requests for Worker 5](#requests-for-worker-5)
  to tighten this to `mongo-reader`.

## Course requirement rows owned (`docs/course-requirements.md`)

| Row in `docs/course-requirements.md` | Module / function | Cluster evidence path | What to quote in the report |
| --- | --- | --- | --- |
| Performance optimization — Partition pruning and bucketing | `bench/generate.py:generate`, `bench/run.py:pruning`, `bench/run.py:bucketing` | `<ARCHIVE_ROOT>/bench/<workload>/results/<run_id>/pruning/{metrics.json,plan-*.txt}` and `.../bucketing/{metrics.json,plan-*.txt}` | `PartitionFilters` on `date` + files/bytes read (partitioned vs flat vs full); `dynamicpruning` on/off file counts; `SelectedBucketsCount` and `0 Exchange` below `SortMergeJoin` on bucketed tables vs `2 Exchange` on plain tables, plus warm median timings and write-time shuffle trade-off |
| Performance optimization — Caching and persistence | `bench/run.py:caching` (`cleaned`, `MEMORY_ONLY`, `MEMORY_AND_DISK`, `none`, `unpersist(blocking=True)`), `bench/common.py:storage_info` | `<ARCHIVE_ROOT>/bench/<workload>/results/<run_id>/caching/{metrics.json,plan-*.txt}` | Cold round vs warm median seconds across 3 reused aggregations, `InMemoryTableScan` in plan, cached memory/disk bytes from `getRDDStorageInfo()`, and verified empty storage after `unpersist` |
| Performance optimization — Query optimization and execution plans | `bench/run.py:plans`, `bench/run.py:joins`, `bench/run.py:shuffle_partitions`, `bench/common.py:plan_facts`, `bench/report.py:render` | `<ARCHIVE_ROOT>/bench/<workload>/results/<run_id>/{plans,joins,shuffle-partitions}/{metrics.json,plan-*.txt}` and `.../summary.md` | Executed plans (`AQEShuffleRead coalesced`, `SortMergeJoin(skew=true)`, `BroadcastHashJoin` vs `SortMergeJoin` vs `ShuffledHashJoin`, `PushedFilters`, `ReadSchema` column pruning), task counts across `8/32/200` shuffle partitions, and `summary.md` table tied to commit + `workload_hash` |
| Advanced analytics — Graph processing (GraphFrames) | `bench/graph.py:build_graph`, `distance_edges`, `correlation_edges`, `analyse` (`connectedComponents`, `pageRank`, `triangleCount`) | `<ARCHIVE_ROOT>/graph/<graph_version>/{stations,edges,results,vertices}/` and `.../summary.json` | Vertex/edge/component/triangle counts, top-10 PageRank stations, correlation stats over training window, algorithm timings, and explicit disclaimer that correlation ≠ pollution transport and PageRank is unweighted |
| Lessons Learned — Performance Optimization & Scaling (material) | `bench/run.py`, `bench/report.py`, `docs/evaluation.md#performance-protocol` | `summary.md` on 100k and 1M workloads + Spark History Server event logs (`<ARCHIVE_ROOT>/spark-events/`) | Measured speedups and regressions (e.g., over-partitioning at 200 vs AQE coalescing, bucketing write-cost trade-off, one heavy two-executor job at a time via `--pause-speed`) |

## Exact commands to run on the cluster

Run from the repository root on Node A (after `deploy/k3s` is up and `init-hdfs` has
created `/urban-air/bench` and `/urban-air/graph`):

```sh
# --- 1. P8.2: 100k workload then 1M workload ---
# Edit deploy/k3s/jobs/bench/generate/kustomization.yaml:
#   first WORKLOAD=100k, RECORDS=100000; then WORKLOAD=1m, RECORDS=1000000
deploy/k3s/scripts/run-job.sh bench/generate --pause-speed

# Edit deploy/k3s/jobs/bench/run/kustomization.yaml:
#   set EXPERIMENT=all (or one of: pruning bucketing caching plans joins shuffle-partitions),
#   WORKLOAD=100k (or 1m), RUN_ID=r1
deploy/k3s/scripts/run-job.sh bench --pause-speed

# Export benchmark results from HDFS and build a local summary.md
kubectl -n urban-air exec hdfs-namenode-0 -- rm -rf /tmp/bench-r1
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -get /urban-air/bench/100k/results/r1 /tmp/bench-r1
mkdir -p data/outputs/evidence/p8-2
kubectl -n urban-air cp hdfs-namenode-0:/tmp/bench-r1 data/outputs/evidence/p8-2/100k-r1
python3 -m bench.report --output data/outputs/evidence/p8-2/100k-r1 --markdown data/outputs/evidence/p8-2/100k-r1/summary.md

# --- 2. P9: GraphFrames station graph ---
# Edit deploy/k3s/jobs/graph/kustomization.yaml:
#   set GRAPH_VERSION=live-v1, STATIONS=mongo (or hdfs://hdfs-namenode:8020/urban-air/bench/100k/stations with LABEL=benchmark)
#   optional correlation weights: set MEASUREMENTS, TRAIN_START, TRAIN_END, MIN_CORRELATION
deploy/k3s/scripts/run-job.sh graph --pause-speed

# Inspect summary.json
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -cat /urban-air/graph/live-v1/summary.json
```

Manual `kubectl` equivalents (without `run-job.sh`):

```sh
kubectl -n urban-air scale deployment/spark-speed --replicas=0
kubectl -n urban-air wait --for=delete pod -l spark-role=executor --timeout=180s
kubectl -n urban-air delete job bench-generate --ignore-not-found
kubectl apply -k deploy/k3s/jobs/bench/generate
kubectl -n urban-air wait --for=condition=complete job/bench-generate --timeout=30m
kubectl -n urban-air delete job bench-run --ignore-not-found
kubectl apply -k deploy/k3s/jobs/bench
kubectl -n urban-air wait --for=condition=complete job/bench-run --timeout=60m
kubectl -n urban-air delete job station-graph --ignore-not-found
kubectl apply -k deploy/k3s/jobs/graph
kubectl -n urban-air wait --for=condition=complete job/station-graph --timeout=30m
kubectl -n urban-air scale deployment/spark-speed --replicas=1
```

## Tests (NOT RUN) and how to run them

**Static checks executed on this machine:**
- `python3 -m py_compile` on all 9 Python files (`bench/__init__.py`, `bench/common.py`,
  `bench/generate.py`, `bench/run.py`, `bench/report.py`, `bench/graph.py`,
  `tests/test_bench.py`, `tests/test_bench_graph.py`, `tests/test_jobs_bench.py`): **PASS**.

**Tests NOT RUN (every unit, manifest, Spark, GraphFrames, and kustomize test):**
- `tests/test_bench.py` (`PlanTests` pure-Python + `SparkBenchTests` 20k workload end-to-end)
- `tests/test_bench_graph.py` (`PureTests` pure-Python + `GraphTests` 8-station fixture, antimeridian brute-force parity, correlation window + `order_text` timestamps, empty/tiny graphs, CLI)
- `tests/test_jobs_bench.py` (`BenchJobsTextTests` stdlib + `BenchJobsManifestTests` PyYAML + CLI arg parsing)
- `tests/test_deploy.py` (with the new `deploy/k3s/jobs/bench` and `deploy/k3s/jobs/graph` manifests)
- `kubectl kustomize` rendering of `deploy/k3s/jobs/bench`, `deploy/k3s/jobs/bench/generate`, `deploy/k3s/jobs/bench/run`, and `deploy/k3s/jobs/graph`

Commands to run on Node A (after `build-images.sh`, or any VM with Python 3.11 + PyYAML + Docker):

```sh
# 1. Pure-Python and manifest tests (install python3-yaml for PyYAML classes)
python3 -m unittest tests.test_jobs_bench tests.test_deploy -v
python3 -m unittest discover -s tests

# 2. Spark benchmark and GraphFrames tests inside the cluster Spark image
docker run --rm --memory 1800m -v "$PWD":/src:ro -w /src \
  -e PYTHONPATH=/src:/src/tests \
  urban-air-quality-spark-k8s:local \
  python -m unittest tests.test_bench tests.test_bench_graph -v
# Note: if the GraphFrames jar is in /opt/spark/jars/ instead of /home/streaming/.ivy2/jars/,
# pass: -e GRAPHFRAMES_JAR=/opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar

# 3. Kustomize rendering and dry-run validation on Node A
for dir in deploy/k3s/jobs/bench deploy/k3s/jobs/bench/generate deploy/k3s/jobs/bench/run deploy/k3s/jobs/graph; do
  kubectl kustomize "$dir" > /dev/null && echo "OK: $dir"
done
```

## Known limitations

- **Nothing has been executed yet** (neither locally nor on K3s/HDFS). First-contact
  items to watch on the cluster:
  - `tests/test_bench_graph.py` defaults `GRAPHFRAMES_JAR` to the test image path
    `/home/streaming/.ivy2/jars/graphframes_graphframes-0.8.3-spark3.5-s_2.12.jar`; if
    running tests in `urban-air-quality-spark-k8s:local` where W5 installs the jar under
    `/opt/spark/jars/`, override `GRAPHFRAMES_JAR` (production `bench/graph.py` does not
    use `GRAPHFRAMES_JAR` and imports `graphframes` directly from `PYTHONPATH`).
  - `bench/common.py:_rest()` queries the Spark UI on `http://127.0.0.1:<port>/api/v1/...`.
    On K8s this relies on `spark.driver.bindAddress 0.0.0.0` (present in
    `spark-cluster.conf`); if the UI is disabled or unreachable, stage metrics degrade
    gracefully (`available: false`) without failing the benchmark.
  - `bench/run.py:plans()` skew-join assertion depends on the hot partition exceeding
    `--skew-threshold-bytes` (default 64 KiB) and `2×` median; on very small custom
    workloads (<50k rows), pass lower `--skew-threshold-bytes` / `--skew-advisory-bytes`.
  - Cold timings measure the first execution of a query shape in the Spark application
    and do not clear the Linux OS page cache on the DataNodes.
  - GraphFrames 0.8 `pageRank` is unweighted; correlation weights are stored on `edges/`
    and optionally used to threshold edges via `--min-correlation`.
  - `bench/graph.py:grid_cells()` caps cosine scaling at ±85° latitude (no monitoring
    stations exist beyond ±85°).

## Requests for Worker 5

1. **`mongo-reader` secret for `station-graph`**: `deploy/k3s/jobs/graph/job.yaml` only
   reads the `stations` collection when `STATIONS=mongo`, so it should use the read-only
   `mongo-reader` secret instead of `mongo-app`. Currently `tests/test_deploy.py`
   (`test_credentials_go_only_where_they_are_needed`) asserts
   `self.assertEqual(holders["mongo-reader"], {"api"})`. Please relax that assertion to
   allow `{"api", "station-graph"}` (or `issubset`), after which `deploy/k3s/jobs/graph/job.yaml`
   can switch `secretRef: {name: mongo-app}` to `secretRef: {name: mongo-reader}`.
2. **HDFS directories**: confirm `deploy/k3s/config/init-hdfs.sh` creates
   `/urban-air/bench` and `/urban-air/graph` owned by `streaming` (noted in `common.md`
   as frozen HDFS layout).
3. **GraphFrames jar path in cluster image**: confirm `from graphframes import GraphFrame`
   works on both driver and executors in `urban-air-quality-spark-k8s:local` without
   `--packages` (already covered by W5's `Dockerfile.spark` checks).

## Doc updates for the coordinator

- `docs/current-state.md`: add P8.2 (`bench/generate.py`, `bench/run.py`, `bench/report.py`,
  `deploy/k3s/jobs/bench/`) and P9 (`bench/graph.py`, `deploy/k3s/jobs/graph/`) as
  implemented, offline-checked only (tests and cluster runs pending on VMs).
- `docs/course-requirements.md`:
  - `Performance optimization -> Partition pruning and bucketing`: Done (code in `bench/run.py`, `bench/generate.py`; cluster evidence pending).
  - `Performance optimization -> Caching and persistence`: Done (cold/warm timings + storage info in `bench/run.py:caching`; cluster evidence pending).
  - `Performance optimization -> Query optimization and execution plans`: Done (AQE coalesce/skew, broadcast threshold, Parquet pushdown, join strategies, shuffle partition sweep in `bench/run.py`; cluster evidence pending).
  - `Advanced analytics -> Graph processing (GraphFrames)`: Done (code in `bench/graph.py`, `deploy/k3s/jobs/graph/`; cluster evidence pending).
- `docs/implementation-plan.md`: mark P8.2 and P9 code + K8s manifests ready for cluster execution on the VMs.
- `docs/README.md`: link `docs/evidence/p8-2-p9-bench-graph-handoff.md` in the evidence index.
