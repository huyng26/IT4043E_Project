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
