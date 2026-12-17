# Validation and assessment evidence

This document defines what proves a phase, not just what tools are installed.
The course's own requirements and their coverage are in
[course requirements](course-requirements.md).

## Test levels

| Level | Proves | Does not prove |
| --- | --- | --- |
| Unit | Pure rules, identities, deterministic faults and arithmetic | External-service behavior |
| Contract | Schema/version compatibility, fixture round trips, API meaning | Deployment health |
| Real-service integration | Kafka/Spark/HDFS/Mongo interaction and partial failure | Capacity on different hardware |
| Kubernetes acceptance | Actual pod distribution, persistence and recovery | Production HA |
| Experiment evaluation | Quality effects on a frozen labeled experiment | Real-world fault prevalence |
| Forecast evaluation | Chronological error/coverage under declared availability | Guaranteed future accuracy |

Existing tests are primarily unit/contract tests and many use fakes. P3 adds a
real integration harness with explicit prerequisites, isolated data and teardown.
Skipped tests must include a reason and cannot satisfy a required phase gate.

## Phase evidence matrix

| Phase | Required evidence |
| --- | --- |
| P0 | Commit/environment, baseline commands/results/skips, contract ledger |
| P1 | Snapshot/catalog hashes, both-domain counts, coverage and weather availability |
| P2 | Fault fixtures, reproducibility, controls, repair/loss/false-positive reports |
| P3 | Node/pod placement, real executors, HDFS replicas, archive checksums and crash recovery |
| P4 | Local/Spark parity, correction/duplicate tests, dirty-key retries, latency |
| P5 | Fixed-cutoff parity, safe publication, invalidation and read-race tests |
| P6 | API schema/contracts, UI workflows and scope isolation |
| P7 | Splits, feature lineage, model card, per-horizon persistence comparison |
| P8 | Reproducible demo, benchmark, recovery, cost and shutdown evidence |
| P9 | Optional graph inputs/edges/algorithm/output and interpretation |

## Quality metrics

For each domain/variable/fault, report eligible, selected, emitted and assessed
counts. Precision = TP/(TP+FP), recall = TP/(TP+FN), with null and reason for zero
denominators. Natural defects are separate from injected-label scoring.

Deterministic representation repair is compared with independently specified
canonical values/identities, usually tolerance 1e-9. Destructive faults should
produce explicit missing/unusable outputs and explain lost coverage; they should
not receive repair credit for inventing an answer.

Report valid-control false positives, unexplained changes, duplicates collapsed,
invalidating corrections, coverage loss/gain, aggregate error and statistical
warning behavior. A delay has no necessary content-level detection signal;
assess ordering/timeliness rather than inventing a detection score.

Flatline/spike warning quality is measured, not required to score 1.0. Fault
selection must exercise the scenario; zero eligible mutations is not a pass.

## Semantic parity

Compare local, speed and batch at equivalent candidate-input coverage, rule,
catalog/mapping and availability policy. Compare identities, current revisions,
values, flags, usability, coverage and aggregate counts. Kafka offsets and
processing timestamps may differ across transport reproductions and are not
semantic equality fields.

For speed/batch comparison, freeze a common archive cutoff and wait for complete
applied state. Do not compare a newer speed result with an older batch result and
call a legitimate correction a discrepancy.

Test order permutations, repeated publications, duplicate revisions, unusable
corrections, malformed payloads, partial weather rows and missing expectations.

## Failure injection

Inject crashes at outbox ACK bookkeeping, executor-partition writes, raw file/
manifest commit, speed product publication and batch pointer publication. Save
before/after coordinates, decisions, current facts and product versions.

Required outcomes: no lost acknowledged input within retained recovery coverage,
no duplicate logical contributions, no partial batch generation visible and no
revival of invalidated values. Record actual recovery time and any unrecoverable
window; do not claim an untested exactly-once guarantee.

## Spark coursework coverage

The course's Spark skill list, where each skill is demonstrated, its status and the
evidence rules are in [course requirements](course-requirements.md#spark-skills).

## Performance protocol

Start at 100,000 events, then 1 million; 5 million is optional after capacity review.
Use an isolated labeled synthetic expansion (`dataset=benchmark`) with stable IDs and
known duplicate/correction rates. Never mix benchmark expansion into live facts,
experiment runs or model targets.

### Synthetic workload (`bench.generate`)

`bench/generate.py` generates deterministic, seeded synthetic data distributed across
executors (`spark.range` + `xxhash64`, no driver loops) under
`<root>/bench/<workload>/`:

- `archive/` — interface-B raw byte envelopes (PM2.5 + weather, configurable duplicate
  and correction rates) partitioned by `date`.
- `hourly/` and `weather_hourly/` — product-shaped station-hour tables derived from the
  same slot functions so they agree with the newest archive revisions, partitioned by
  `date`.
- `stations/` — station dimension with coordinates grouped into city clusters.
- `workload.json` — parameters, exact duplicate/correction counts, table byte/file
  counts and `workload_hash`.

### Benchmark suite (`bench.run` and `bench.report`)

`bench/run.py` runs six experiments (individually or via `all`) on a generated workload
and writes `<output>/<experiment>/metrics.json`, one `plan-<case>.txt` per case
(formatted executed plan captured after an action runs), and `<output>/summary.md`:

| Experiment | What it compares | Executed-plan evidence checked |
| --- | --- | --- |
| `pruning` | `partitionBy("date")` vs unpartitioned copy with same file count vs full scan; dynamic partition pruning (fact ⋈ filtered `date_dim`) on/off | `PartitionFilters` on `date`, `dynamicpruning`, fewer files/bytes scanned, identical rows |
| `bucketing` | `bucketBy(n, "station_id").sortBy("station_id", "hour_start")` via `saveAsTable` in `<root>/bench/<workload>/warehouse` (in-memory catalog, no metastore service) vs non-bucketed tables for join and `GROUP BY` | `SelectedBucketsCount`, 0 `Exchange` below `SortMergeJoin` on bucketed tables vs 2 `Exchange` on plain tables, identical rows |
| `caching` | Reused cleaned PM2.5 frame across 3 aggregations × repeated rounds with `none`, `MEMORY_ONLY`, `MEMORY_AND_DISK` | Cold/warm timings, `InMemoryTableScan`, storage memory/disk via `getRDDStorageInfo()`, empty storage after explicit `unpersist(blocking=True)` |
| `plans` | AQE on/off (shuffle partition coalescing), AQE skew join on/off with an injected hot station (`openaq:1`), `autoBroadcastJoinThreshold` sweep (`-1`, `1024`, `10 MiB`), Parquet `filterPushdown` on/off vs opaque expression (`lower(station_id)`) and column pruning | `AQEShuffleRead` (`coalesced`), `SortMergeJoin(skew=true)`, executed join strategy (not hint), `PushedFilters`, `ReadSchema`, input bytes |
| `joins` | `broadcast`, `merge`, `shuffle_hash` hints on fact-dim (`hourly` ⋈ `stations`) and fact-fact (`hourly` ⋈ `weather_hourly`), plus no-hint default AQE | Records both requested strategy and executed strategy (`BroadcastHashJoin`, `SortMergeJoin`, `ShuffledHashJoin`), timings, shuffle bytes |
| `shuffle-partitions` | `spark.sql.shuffle.partitions` sweep (default `8,32,200`) with AQE off and on | Task counts, timings, shuffle write bytes, identical results |

Every `metrics.json` records cold/warm wall times (cold = first execution of the query
shape in this Spark application; it does not flush the OS page cache), result row counts,
file-scan SQL metrics (`files_read`, `bytes_read`, `partitions_read`, `output_rows`),
stage metrics from the Spark status REST API (input/shuffle/spill bytes and task count),
and an environment block (Spark conf with secrets redacted, executors, commit, dirty
tree, workload hash).

### Running on the cluster

Pause `spark-speed` before running any two-executor benchmark job so executors do not
contend and timings reflect a quiet cluster (`run-job.sh --pause-speed` scales
`spark-speed` down and restores it on exit):

```sh
# 1. Generate a synthetic workload (edit WORKLOAD/RECORDS in deploy/k3s/jobs/bench/generate/kustomization.yaml)
deploy/k3s/scripts/run-job.sh bench/generate --pause-speed

# 2. Run benchmarks (edit EXPERIMENT, WORKLOAD, RUN_ID in deploy/k3s/jobs/bench/run/kustomization.yaml)
deploy/k3s/scripts/run-job.sh bench --pause-speed

# 3. Copy results from HDFS and regenerate a combined Markdown table locally if runs were split
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -get /urban-air/bench/100k/results/r1 /tmp/bench-r1
kubectl -n urban-air cp hdfs-namenode-0:/tmp/bench-r1 ./data/outputs/evidence/p8-2/r1
python3 -m bench.report --output ./data/outputs/evidence/p8-2/r1 --markdown ./data/outputs/evidence/p8-2/r1/summary.md
```

Local / direct CLI equivalents (same modules and flags):

```sh
python -m bench.generate --root /tmp/urban-air --workload 100k --records 100000 --stations 200 --master 'local[2]'
python -m bench.run all --root /tmp/urban-air --workload 100k --output /tmp/urban-air/bench/100k/results/r1 --reps 3 --master 'local[2]'
python -m bench.report --output /tmp/urban-air/bench/100k/results/r1 --markdown /tmp/urban-air/bench/100k/results/r1/summary.md
```

Also record pipeline-level metrics during end-to-end sessions: input bytes/rate, domains,
partitions, record sizes, corruption mix, hardware, resource requests/limits, trigger
settings, archive throughput/lag, publication-to-serving p50/p95/max, batch duration,
and peak memory/disk. The initial p95 target is below two minutes under the declared
workload; report startup and steady-state separately, queueing explicitly, and source
publication age separately from pipeline processing latency.

Run repeated measurements (`--reps 3` or higher) and report variability; do not
extrapolate a tiny fixture to global scale. A slower optimization is a valid measured
finding and is reported as is.

## Evidence artifact manifest

Each report records task/phase, commit, dirty-tree status, image/dependency versions,
command, UTC start/end, config/snapshot hashes, scope/run/rules, hardware, result,
skips, known limitations and hashes/locations of associated artifacts.

Generated evidence belongs under ignored outputs, with small sanitized summaries
and an index retained for collaboration. Historical reports stay labeled historical.
No screenshot alone proves data correctness or recovery.

## Final acceptance

The demo must cover both domains, normal/noisy comparison, deterministic repair,
destructive loss, correction-to-null, stream restart, archive replay, batch
publication, per-key serving selection and forecasting with availability checks.

All required gates must have evidence or an explicit unresolved blocker.
Do not count a placeholder API, local-only Spark, retrospective weather mislabeled
causal, or an installation screenshot as completed core functionality.

## Station graph (P9)

`bench/graph.py` builds an optional GraphFrames station graph for exploratory spatial
and co-movement analysis without adding dependencies to the core Lambda path.

### Inputs and edge construction

- **Vertices**: stations from MongoDB (`--stations mongo`, reading `stations` with
  non-null `geo` and excluding mobile stations) or a Parquet/JSON file with
  `station_id`, `latitude`, `longitude`, optional `country_code` and `locality`.
  Invalid coordinates and duplicate `station_id`s are dropped and counted.
- **Distance edges**: undirected station pairs (`src < dst`) within `--max-km`
  (great-circle haversine distance). Candidate pairs come from a latitude/longitude grid
  whose longitude columns divide 360 degrees evenly (avoiding narrow sliver cells at the
  antimeridian) joined only across the 3×3 neighbouring cells, avoiding a full
  `N × N` cross join.
- **Optional correlation weights**: with `--measurements <pm25_hourly_parquet>` and an
  explicit training window (`--train-start`, `--train-end`, ISO-8601 UTC; parsed as
  timestamps so both `Z` and batch `order_text` `.000000+00:00` values compare cleanly),
  each distance edge records `paired_hours` and the Pearson `correlation` of usable
  hourly PM2.5 when `paired_hours >= --min-pairs` (otherwise `null`). `--min-correlation`
  optionally prunes weak edges. Keep the training window strictly before any forecast
  origin under evaluation so edges never leak future data.

### Algorithms and outputs

Using the GraphFrames jar pre-installed on the Spark classpath and `PYTHONPATH` of
`urban-air-quality-spark-k8s:local` (no `--packages` at runtime), the job runs:

1. **Connected components** (`graph.connectedComponents()`, using `--checkpoint-dir` on
   HDFS on the cluster), with deterministic `component_id = min(station_id)` per
   component.
2. **PageRank** (`graph.pageRank(resetProbability=0.15, maxIter=--pagerank-iterations)`).
3. **Triangle count** (`graph.triangleCount()`).

Empty graphs (0 vertices) and edge-less graphs (0 edges) are valid results and record
explicit `algorithms.skipped` reasons without failing. Results are written to
`<root>/graph/<graph_version>/`:

- `stations/` — cleaned input stations (Parquet)
- `edges/` — undirected edges with `distance_km`, `paired_hours`, `correlation` (Parquet)
- `results/` — per-station `component_id`, `component_size`, `degree`, `pagerank`, `triangle_count` (Parquet)
- `vertices/` — `stations` joined with `results` (Parquet)
- `summary.json` — counts, thresholds, component sizes, edge correlation summary, top-10
  PageRank stations, algorithm timings, environment metadata and the interpretation notice.

### Running on the cluster

Pause `spark-speed` first (edit `deploy/k3s/jobs/graph/kustomization.yaml` to set
`GRAPH_VERSION`, `STATIONS`, and optionally `MEASUREMENTS`/`TRAIN_START`/`TRAIN_END`):

```sh
deploy/k3s/scripts/run-job.sh graph --pause-speed

# Inspect summary.json on HDFS
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -cat /urban-air/graph/<GRAPH_VERSION>/summary.json
```

### Interpretation and caveats

- **Correlation is not pollution transport.** An edge means two stations are within
  `--max-km` and, when weighted, that their PM2.5 moved together during the training
  window. Co-movement can reflect shared meteorology, synoptic events, diurnal traffic
  cycles or sensor artifacts; the absence of an edge does not rule out transport.
- **Unweighted PageRank.** GraphFrames 0.8 `pageRank` ignores edge weights, so PageRank
  reflects topological centrality in the thresholded proximity/correlation graph only.
- **Grid latitude cap.** Longitude cell width is bounded at ±85° latitude (no OpenAQ
  stations lie beyond ±85°).
