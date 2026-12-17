# Streaming and raw archival

## Implemented live path

```text
OpenAQ / Open-Meteo → collector outbox → Kafka → Spark → serving MongoDB
```

`streaming.spark` subscribes to four live topics:

| Topic | Projection |
| --- | --- |
| `air_quality_raw` | Revisions, current measurements, latest detailed measurements |
| `weather_raw` | Weather vintages |
| `air_quality_latest` | Source latest snapshots |
| `source_catalog` | Catalog and station-weather mappings |

`streaming.processing` validates envelopes/identities, prepares source facts and
preserves malformed records with raw bytes in `stream_rejections`.

Spark 3.5.8 uses `foreachBatch` and executor-partition MongoDB writes. Each
partition owns a client. Only bounded offset summaries are collected to the
driver after writes succeed. Defaults are a 30-second trigger and 10,000 offsets
per trigger. Completed batch offsets are recorded in serving control state.

Write/rejection-storage failures fail the batch. Spark retries using the durable
checkpoint. Deterministic identities and guarded revisions prevent duplicate
logical facts and stale updates. This is at-least-once execution, not a transaction
spanning Kafka/MongoDB. Existing catalog writes still need versioned dependency
handling for the target Lambda serving protocol.

## Existing development commands

```sh
docker compose --profile pipeline up -d --build --wait
docker compose logs -f crawler spark
```

Set `.env` credentials first; see [collectors](collectors.md). Compose uses
`local[2]`, Java 17 and a named checkpoint volume, not distributed executor pods.

For host execution with Java 17 and installed dependencies:

```sh
.venv/bin/python -m pip install -e '.[collectors,streaming]'
docker compose --profile kafka up -d --wait
.venv/bin/python -m streaming.spark --checkpoint data/checkpoints/spark-mongo
```

Run the publisher separately. `--available-now` drains available input and exits.
Starting offsets apply only to a new checkpoint; restart follows saved offsets.
Do not run host/container writers concurrently against the same serving state or
share a checkpoint across different queries.

`failOnDataLoss=true` exposes expired offsets. Seven-day Kafka retention is not a
durable archive. Existing live commands do not inject noise.

## Implemented quality path

`streaming.quality_spark` runs separately against `quality_replay_raw`, with an
explicit run ID, isolated experiment database and checkpoint. It uses the shared
PM2.5 rules and writes decisions, receipts and wrapper/conflict rejections.

Same delivery ID/payload produces one decision; another Kafka publication adds
receipts. Same ID/different bytes is a conflict. Malformed inner bytes produce a
quarantine decision; invalid wrappers produce transport rejections. Other run IDs
are skipped rather than mixed.

The CLI's topic-prefix allowance is currently broader than exact dispatcher
support. Keep the default topic until P1 changes validation/dispatch together.
See [quality experiment runbook](data-quality.md#running-the-experiments) for runnable commands.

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

## Target speed processing — P4

1. Dispatch supported source/experiment contracts with explicit isolation.
2. Apply shared rules-v2 for PM2.5/weather.
3. Persist decisions, source revisions/vintages and receipts idempotently.
4. Register affected-key invalidations through a recoverable change journal.
5. Resolve current revisions and recompute complete affected hourly keys.
6. Publish only if dependency versions still match; persist explicit null results.
7. Produce coverage/quality/freshness products from unique decisions/facts.

Never increment counters per retry without an idempotency key. Rebuild counts from
stored unique decisions or use a tested guarded contribution ledger. Normal/noisy
runs have independent state even when their source event IDs match.

Use Spark transformations, partition-local work and distributed joins/aggregates.
Full-dataset `collect()` or conversion to local pandas is not the distributed
implementation. Bounded run/cutoff metadata can be collected.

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
retraction, partial weather usability and safe recovery after partial writes.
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
