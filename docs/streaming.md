# Streaming and raw archival

## Live path

```text
OpenAQ / Open-Meteo → collector outbox → Kafka → Spark (speed) → serving MongoDB
```

`streaming.speed --scope live` is the live Spark job (P4; it replaces `streaming.spark` in
`deploy/k3s/spark-speed.yaml`). It subscribes to four topics:

| Topic | Projection (strict, unchanged) | Speed products |
| --- | --- | --- |
| `air_quality_raw` | Revisions, current measurements, latest detailed measurements | Hourly PM2.5 |
| `weather_raw` | Weather vintages | Weather variables |
| `air_quality_latest` | Source latest snapshots | none |
| `source_catalog` | Catalog and station-weather mappings | none |

`streaming.processing` still validates envelopes/identities, prepares source facts and keeps
malformed records with raw bytes in `stream_rejections`. Spark 3.5.8 uses `foreachBatch` and
executor-partition MongoDB writes. Defaults are a 30-second trigger and 10,000 offsets per
trigger. `streaming.spark` stays as the projection-only job (and the rollback path); never run
both against the same serving database.

Write failures fail the batch and Spark retries from the checkpoint. Deterministic identities,
insert-only facts and guarded publication make that safe. This is at-least-once execution with
exactly-once *results*, not a transaction spanning Kafka and MongoDB.

## Speed layer — P4

Status: code and unit/Spark fake-store tests written (static checks only on the authoring host;
pending execution on the cluster VM). **Nothing here has run against real Kafka, MongoDB, HDFS or
a cluster.** See the [handoff](evidence/p4-speed-layer-handoff.md) for what ran and what did not.

### One engine, two scopes

| | live | experiment |
| --- | --- | --- |
| Command | `python -m streaming.speed --scope live` | `python -m streaming.speed --scope experiment --run-id R --topics T --available-now` |
| Topics | the four above | one or more of `quality_replay_raw` (wrapper v1), `quality_replay_normal`, `quality_replay_noisy` (wrapper v2) |
| Rules | rules-v2 (`--rule-version`) | rules-v2, or rules-v1 for wrapper v1 |
| Database | `MONGO_DATABASE` (`urban_air_quality`) | `QUALITY_MONGO_DATABASE` (`urban_air_quality_quality`), refused if live/collector |
| Serving keys | scope `live`, run `live` | scope `experiment`, run = `--run-id` |
| Checkpoint | `<ARCHIVE_ROOT>/checkpoints/speed/live/live/v4` | `<ARCHIVE_ROOT>/checkpoints/speed/experiment/<run>/v1-<topic hash>` |

Code: `streaming/speed_core.py` (plain Python, the executable specification),
`streaming/speed.py` (Spark stages and CLI), `database/speed.py` (collections).

**Exact topic allowlist (P4.1).** `streaming.quality.contracts_v2.EXPERIMENT_TOPICS` is the only
list. The wrapper v1 publisher accepts exactly `quality_replay_raw`; `streaming.quality_spark`
(v1 decisions only) accepts exactly `quality_replay_raw`; `streaming.speed` accepts any subset of
the three; `deploy/k3s/config/create-topics.sh` creates exactly those. There is no prefix match
anywhere, which resolves the old CLI/dispatcher mismatch. `tests/test_speed_core.py` checks the
script against the list.

### One micro-batch

1. **Decide.** Each record goes through the shared rules (`streaming.products.decide_record`),
   the same function the batch layer uses, so speed and batch cannot disagree about a record.
   Live also runs the strict projection above, which may reject a record the shared rules would
   repair; the products follow the shared rules, the projections stay strict (P4.1: shared
   preprocessing, strict source-envelope checks and raw rejections retained).
   Experiments store decisions and receipts in `quality_decisions`/`quality_receipts` like
   `streaming.quality_spark` (rules-v1 on wrapper v1 keeps the v1 decision shape); wrapper
   faults and conflicting redeliveries go to `quality_rejections`; records the rules cannot
   process at all go to `speed_rejections` (experiment) or `stream_rejections` (live).
2. **Register, write, apply.** For each product key a decision changes: `register_change`
   *before* the fact, then the insert-only fact in `speed_facts`, then `mark_applied`. A
   decision already stored under another Kafka position is a duplicate and writes nothing. A
   PM2.5 change also registers the station's later hours that already have a key, because
   warnings-v1 reads up to 24 h of history.
3. **Recompute.** Every affected key plus up to `--dirty-limit` dirty keys (the retry list) is
   recomputed from *all* its stored facts: `begin_recompute` → `pm25_hour_product` /
   `weather_product` → `publish_speed`. Publishing is refused if an input changed meanwhile (up
   to 3 attempts, then the key stays dirty). Unusable results are explicit null products.
4. **Finish.** The driver `advance_frontier`s the batch's product-topic offsets (topic epochs are
   Kafka topic IDs, like the archive's; `--gap-epoch` has the archive's meaning), writes one
   `speed_batches` document and prints one JSON log line.

Counts never come from counters: coverage, observation and usable counts are recomputed from the
stored unique facts, so retries, restarts and duplicate delivery cannot change them. A null
correction retracts a mean because revisions are selected before usability; a missing weather
variable never touches the others; coverage is in [0,1] or null with a reason; a stale
recomputation cannot publish.

Executors do the writing (one MongoDB client per partition). The driver only receives one small
metrics row per partition and the distinct affected keys' identifiers through a shuffle
(`reduceByKey`), never records. Dirty keys are retried when the next batch arrives; an idle
stream does not retry until new data comes.

### Product contexts

`--catalog-file` (same format as the batch job) supplies the coverage catalog; without it
coverage is null with `catalog_not_provided`. A key computed with a catalog records
`catalog_version`, so a batch generation built without that catalog is not served for it. The
experiment run and station catalog are written for the API: the first wrapper seen registers the
immutable `experiment_runs` document (run ID, comparison ID, mode, snapshot hash, rule version,
injector version if given, `created_at`) and each PM2.5 station seen gets a minimal row in
`stations` (stationary, `pm25`; names and coordinates stay null because the snapshot has none);
`--catalog-file`/`--mapping-file` add stations and `station_weather` rows at start-up.
`python -m streaming.run_admin register-run --run-dir <paired run> [--injector-version V]`
registers both modes before any job runs. First writer wins; a run ID with another comparison
or mode is an error.

### Metrics (P4.5): `speed_batches`

One document per micro-batch, in the live or experiment database. `_id` is a BSON `ObjectId`
(so cluster monitoring can read its timestamp for staleness checks), and `batch_key` is a unique
`<query>|<checkpoint version>|<batch id>` string (a retried batch replaces its metrics and
increments `attempts` without changing `_id`). TTL 14 days on `created_at`; the only TTL in the
layer. Also printed as one JSON line (`"event": "speed_batch"`) and visible in the Spark UI
(port 4040) as job group `<query>-<batch id>`.

| Field | Meaning |
| --- | --- |
| `_id`, `batch_key` | BSON `ObjectId` (timestamp for staleness checks); unique `<query>|<checkpoint_version>|<batch_id>` |
| `scope`, `run_id`, `rule_version`, `query`, `checkpoint_version`, `batch_id` | identity |
| `input_rows` | Kafka records in the batch |
| `outcomes` | `accepted`, `quarantined`, `rejected`, `other_run`, `not_processed`, `conflicts` (records) |
| `decisions` | decided records by disposition (`accepted`, `quarantined`) |
| `duplicates` | decided records already stored from another Kafka position |
| `projection_rejections` | live: strict source-envelope rejections |
| `facts_written`, `not_hourly` | new fact rows; accepted records that feed no hourly product |
| `keys` | `affected`, `dirty_retried`, `recomputed`, `published`, `retry_stale`, `pending`, `failed` |
| `dirty_backlog` | keys still without a published product after the batch |
| `max_source_age_seconds` | oldest-capture age at processing: max(processing time − `collected_at`) |
| `max_processing_lag_seconds`, `mean_...` | Kafka publication time → product publication, over affected keys |
| `offsets` | per topic/partition `first_offset`, `last_offset` |
| `started_at`, `finished_at`, `duration_seconds`, `created_at` | timing |

Source age and processing lag are independent: a stale source with a fresh processor shows high
age and low lag; a stuck processor shows high lag. Backpressure: lower
`--max-offsets-per-trigger` when `duration_seconds` approaches the trigger interval or lag grows;
raise `--trigger-seconds` rather than overlapping batches. Archive lag is read from the archive
query, not here; the archive and speed checkpoints are separate.

### Cluster commands

```sh
# live speed layer (replaces the old job; STREAMING_CHECKPOINT_LOCATION points to v2,
# leaving the v1 checkpoint in place)
kubectl apply -k deploy/k3s
kubectl -n urban-air logs deploy/spark-speed -f | grep '"event": "speed_batch"'

# one experiment run, after its replay is published (pauses live spark-speed via run-job.sh)
cd deploy/k3s/jobs/speed-experiment && sed -i 's/REPLACE-ME/<run-id>/' kustomization.yaml && cd -
deploy/k3s/scripts/run-job.sh deploy/k3s/jobs/speed-experiment
# or manually (after scaling deployment/spark-speed to 0):
kubectl -n urban-air delete job/speed-experiment --ignore-not-found
kubectl apply -k deploy/k3s/jobs/speed-experiment
kubectl -n urban-air logs job/speed-experiment -f

# rollback of the live job: scale spark-speed to 0, restore the old args
# (streaming.spark, STREAMING_CHECKPOINT_LOCATION=.../checkpoints/speed/live/live/v1), scale to 1
```

Run the experiment Jobs one at a time and not during batch or training (see
[deployment](deployment.md)); normal and noisy runs have independent state.

## Local development commands

```sh
docker compose --profile pipeline up -d --build --wait   # Compose still runs streaming.spark
docker compose logs -f crawler spark
```

Set `.env` credentials first; see [collectors](collectors.md). Compose uses `local[2]`, Java 17
and a named checkpoint volume, not distributed executor pods. For host execution with Java 17:

```sh
.venv/bin/python -m pip install -e '.[collectors,streaming]'
docker compose --profile kafka up -d --wait
.venv/bin/python -m streaming.speed --scope live --checkpoint-root data \
    --epoch air_quality_raw=local --epoch weather_raw=local \
    --epoch air_quality_latest=local --epoch source_catalog=local
```

`--epoch` replaces the Kafka topic-ID lookup that the cluster uses. Run the publisher separately.
`--available-now` drains the available input and exits. Starting offsets apply only to a new
checkpoint; a restart follows the saved offsets. Do not run host/container writers concurrently
against the same serving state, or share a checkpoint across different queries.
`failOnDataLoss=true` exposes expired offsets; seven-day Kafka retention is not a durable archive.
Existing live commands do not inject noise.

## Skipping a backlog

A large backlog or backfill can be left to the batch layer. Never just start at the newest
offset: later corrections are recomputed from all stored facts. With the speed job stopped:

1. Build and activate a batch generation; note `manifest_id` in its manifest.
2. Freeze the same cutoff: `streaming.archive cutoff --manifest-id <id> --output cutoff.json`.
3. Run `streaming.speed_skip --archive-root <root> --cutoff-file cutoff.json`. It refuses if the
   active generation does not cover the cutoff, and can be repeated after a failure.
4. Raise `LIVE_CHECKPOINT_VERSION`, and start `streaming.speed` on that new checkpoint with the
   printed `starting_offsets`. Keep the old position for `source_catalog`, because the station
   list is built from it.

Do not roll back to an older generation afterwards. Measured example:
[speed optimization](evidence/speed-optimization-2026-12-21.md).

## Quality path (wrapper v1)

`streaming.quality_spark` is the earlier experiment-only job. It still reads exactly
`quality_replay_raw` and stores v1 decisions and receipts; `streaming.speed --scope experiment`
does the same plus products and covers wrapper v2. Same delivery ID/payload produces one decision;
another Kafka publication adds receipts; same ID with different bytes is a conflict; malformed
inner bytes are a quarantine decision; invalid wrappers are rejections; other run IDs are skipped.
See the [quality experiment runbook](data-quality.md#running-the-experiments).

## Archive query — P3

`streaming.archive` is implemented; see [operations](deployment.md#raw-archive) for
commands. A separate query archives every live/experiment record before quality
filtering. It preserves raw bytes, keys, headers and broker coordinates and commits verified
contiguous ranges. Its checkpoint is independent of speed processing.

Do not derive archive progress from the MongoDB projection checkpoint. Crash-safe
file/manifest publication, gap detection and checksum validation follow
[batch/serving](batch-serving.md).

Catalog/mapping history must be retained with data so batch can reproduce the
same eligibility and joins. Snapshot export references a committed cutoff.

## Event time and late data

Authoritative current facts accept late corrections. Watermarks may bound a
diagnostic streaming window, but must not silently drop the only path that can
invalidate an old value. Data beyond a diagnostic watermark still enters the raw
archive, fact state and correction/rebuild path.

Demonstrate append/update/complete output modes in suitable bounded diagnostic
queries, clearly separated from authoritative MongoDB serving writes. Save query
plans, watermark settings and dropped-late diagnostic metrics.

## Resource and operational behavior

Use one writer per state namespace until concurrency is explicitly designed.
Configure backpressure by measured batch duration and lag. Record trigger duration,
input rate, retry count, rejected/quarantined counts, source age, processing lag,
archive lag and dirty-key backlog.

Keep live monitoring and normal/noisy heavy replays schedulable within the cluster
budget: run bounded experiment modes sequentially when needed, using the same
saved inputs. Batch/training can drain/pause speed jobs to release executors;
their latency reports must state the paused periods.

## Acceptance

P4 requires local/Spark semantic parity, duplicate/order invariance, correction
retraction, partial weather usability and safe recovery after partial writes. The tests are in
`tests/test_speed_core.py` (engine vs `streaming.products.build_products`) and
`tests/test_speed_spark.py` (Spark stages, crash and restart from a checkpoint); neither has been
run on the cluster.
P5 adds fixed-cutoff batch parity and read fencing. Fake-service unit tests alone
do not satisfy real Kafka/Spark/HDFS recovery gates.

## Diagnostic streaming demos (P4.6)

`streaming.demos` provides six isolated **diagnostic** Spark jobs that demonstrate
the coursework Spark features not used in the authoritative serving path (which
relies on `foreachBatch`, revision selection before usability, and native Spark
DataFrame expressions).

**Isolation rule:** diagnostic streaming queries never write to serving MongoDB
and never share checkpoints with `streaming.spark`, `streaming.archive`, or
`streaming.speed`. Their checkpoints live under `checkpoints/diagnostics/...` and
their evidence bundles live under `diagnostics/<demo>/<run-ts>/`. Late events
dropped by the diagnostic watermark still reach the immutable raw archive and the
authoritative correction-aware speed/batch path.

### CLI and evidence layout

```sh
python -m streaming.demos <demo> \
  --source <topics-or-path> \
  --output-root <local-or-hdfs-diagnostics-root> \
  [--available-now | --max-seconds N]
```

Every demo writes `<output-root>/<demo>/<run-ts>/` containing:

- `plan.txt`: formatted Spark physical plan(s) (`explainString(..., "formatted")`)
- `progress.json` (streaming demos): `lastProgress`, `recentProgress`, and extracted
  state-operator metrics (`numRowsTotal`, `stateMemory` / `memoryUsedBytes`,
  `numRowsDroppedByWatermark`)
- `result-sample.json`: small deterministic output sample and summary counts
- `timings.json`: elapsed wall-clock timings, row counts, and demo metadata
- `README.md`: short summary of what the run demonstrates and isolation caveats

### Implemented demos

| Demo (`<demo>`) | Module | What it demonstrates |
| --- | --- | --- |
| `output-modes` | `streaming/demos/output_modes.py` | `append` (parsed decisions to Parquet), `update` (per-station running counts via `foreachBatch`), and `complete` (bounded `(topic, domain, disposition)` totals to memory sink) |
| `watermark` | `streaming/demos/watermark.py` | Event-time 1-hour PM2.5 tumbling window per station with configurable `withWatermark` (default `24 hours`) and `dropDuplicatesWithinWatermark(["delivery_id"])`, reporting `numRowsDroppedByWatermark` |
| `stateful` | `streaming/demos/stateful.py` | Per-station `GroupedData.applyInPandasWithState` tracking `last_value`, consecutive `flatline_count`, `reading_count`, EWMA, and `spike_flag` with processing-time or event-time timeout and checkpoint recovery under `checkpoints/diagnostics/stateful/` |
| `udfs` | `streaming/demos/udfs.py` | Vectorized `pandas_udf` (`ArrowEvalPython`) vs identical native Spark Catalyst expressions for PM2.5 air-quality band + usability classification, with parity verification and timing comparison |
| `custom-agg` | `streaming/demos/custom_agg.py` | Coverage-weighted PM2.5 grouped-aggregate `pandas_udf` (`Series, Series -> float`) used in both `groupBy("station_id", "day").agg(...)` (`AggregateInPandas`) and `Window.partitionBy("station_id").orderBy("epoch").rangeBetween(-23h, 0)` (`WindowInPandas`) |
| `advanced-agg` | `streaming/demos/advanced_agg.py` | `percentile_approx` (p50/p90/p95/p99), `rollup`/`cube` over `(domain, station_id, day)` with `grouping_id` (`Expand`), and rolling 24h `rangeBetween` mean + sample/pop std (references `streaming/spark_products.py` for weather pivot/unpivot rather than duplicating it) |

**Memory bound for `custom-agg`:** grouped-aggregate `pandas_udf` performs no
partial (map-side) aggregation, so Spark materializes each group's rows into
executor Arrow/Pandas buffers before invoking Python. Grouping by
`(station_id, day)` bounds each group to at most 24 hourly rows (<1 KiB payload);
partitioning the rolling window by `station_id` bounds each partition to one
station's hourly history (~720 rows / ~12 KiB per 30 days), safely inside the
3 GiB executor envelope. Never apply a grouped-aggregate `pandas_udf` over an
unpartitioned global window.

**Spark 3.5 behaviours the demos rely on** (found when the Spark tests first ran
in CI; each has a test in `tests/test_spark_demos.py`):

- A grouped-aggregate `pandas_udf` cannot share an `agg()` with built-in aggregates
  (`INVALID_PANDAS_UDF_PLACEMENT`). `custom-agg` aggregates them separately and joins
  on `(station_id, day)`.
- A `pandas_udf` returning a struct must declare its fields nullable; Arrow returns
  them nullable and a mismatch fails the task ("Invalid schema from pandas_udf").
- With `ProcessingTimeTimeout`, `applyInPandasWithState` asks for a no-data batch
  after every batch, so an `availableNow` query never ends. `stateful` turns off
  `spark.sql.streaming.noDataMicroBatches.enabled` for drain-and-exit runs; timeouts
  then fire in the next data batch.
- A micro-batch drops late rows against the watermark of the *previous* batch, so a
  row is dropped only from the second batch after the watermark has passed it.

### Running on K3s

Edit `deploy/k3s/jobs/spark-demos/kustomization.yaml` (`DEMO`, `SOURCE`,
`OUTPUT_ROOT`, `MAX_SECONDS`), then run:

```sh
kubectl -n urban-air delete job spark-demos --ignore-not-found
kubectl apply -k deploy/k3s/jobs/spark-demos
kubectl -n urban-air wait --for=condition=complete job/spark-demos --timeout=15m
kubectl -n urban-air logs job/spark-demos
```

The Job uses `serviceAccountName: spark-driver`, `urban-air-quality-spark-k8s:local`
(`imagePullPolicy: Never`), and mounts `spark-config` at `/etc/spark-k8s` so
cluster executors spread across both nodes and event logs appear in the Spark
History Server.
