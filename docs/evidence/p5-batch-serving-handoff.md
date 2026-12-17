# P5 — batch rebuild and reconciled serving (code slice)

**Task/commit:** P5.1–P5.6 on `feat/p5-batch-serving`, based on main `01426c4`; not
committed or merged when this was written.

**Scope:** code and tests only. Nothing ran on real source data, a P3-produced archive,
HDFS, Kubernetes or the cloud. P4 does not exist, so the speed side was tested only through
its writer functions. **The P5 gate is not claimed.**

## Implemented behavior

| Task | Implementation |
| --- | --- |
| P5.1 | `streaming/quality_batch.py` and `streaming/live_batch.py`: one job over the archive cutoff document, live envelopes and experiment wrappers v1/v2, shared rules-v1/v2 |
| P5.2 | `streaming/products.py` (plain-Python reference) and `streaming/spark_products.py`: revisions before usability, PM2.5 hours, weather vintages, coverage, quality summaries |
| P5.3 | `database/products.py`: immutable generations, owner fencing, count and content validation, compare-and-swap pointer, guarded rollback |
| P5.4 | `database/serving.py`: `ServingResolver` (interface C) and writer-side functions for P4 |
| P5.5 | Rule-version rebuilds; `streaming/batch_admin.py` compare (changed hours, re-decided quarantine), explicit promotion |
| P5.6 | `tests/test_products.py`, `test_generations.py`, `test_serving.py`, `test_batch_spark.py`, `test_batch_session.py` |

Spark features used where natural: one `mapPartitions` rule stage; windows for revision,
vintage and delivery selection and rolling 24 h statistics/warnings; conditional and
higher-order aggregation; explode/pivot of weather variables; broadcast joins (cutoff
ranges, catalog, mappings); sort-merge join of PM2.5 and weather; date-partition pruning in
`compare`; persist/unpersist; `--explain-path`.

## Contract versions and compatibility

New: product schema v1. Unchanged: source envelope v1, serving v2, quality v1, wrapper and
decision v1/v2, rules-v1/v2, live jobs. `rebuild_quality_views` replaced a placeholder that
had no callers. Interfaces A, B and C are implemented as given. Choices within them, all in
[batch-serving](../batch-serving.md#p5-implementation):

- dependency records are rule-independent and embed the speed product;
- a pagination cursor is bound to its generation; an outdated one returns `stale`;
- a quarantined delivery is placed in summary windows by broker time.

## Commands and results (2026-12-07)

| Command | Result |
| --- | --- |
| `.venv/bin/python -m streaming.replay --strict data/sample_measurements.jsonl` (3.14, `.[collectors]`) | Exit 0 |
| `.venv/bin/python -m unittest discover -s tests` (same) | 332 tests OK, 2 skips (Spark module; real-Mongo concurrency) |
| `python3 -m unittest discover -s tests` (3.14 and 3.11, no extras) | 247 tests OK, 20 optional-dependency skips |
| Spark image: `test_batch_spark test_generations test_serving test_products` | 104 tests OK, 1 skip (fake-only simulation), 87 s |
| Spark image: `quality_batch`, `live_batch`, `batch_admin` as real processes | Exit 0; a lost publication exits 3 |

"Spark image" is the existing `urban-air-quality-spark:local` (Python 3.11, Spark 3.5.8,
Java 17), 2.2 GiB limit, local[2], with the worktree mounted read-only, plus a disposable
MongoDB 8.0 container (1 GiB). Commands are in
[batch-serving](../batch-serving.md#tests). Both containers were removed. The host's
Java 25 cannot run Spark 3.5, and no pyspark is installed there.

**Break-it checks:** 19 deliberate faults in the resolver, generations and reference
products, and 5 in the Spark job (revision order, duplicates, warning causality, vintage
order, conflicting copies) all failed a test. The first pass found two untested guards
(outdated speed product, racing read), which now have tests.

The resolver corner-case matrix is in [batch-serving](../batch-serving.md#tests). Failure
injection covered: Parquet write, Mongo row write and validation failing; a competing build
winning; a resumed build fencing the old one; crash after validation and after the swap.

## Generation manifest example (shortened)

```json
{"generation_id": "g2", "product_schema_version": 1, "scope": "live", "run_id": "live",
 "rule_version": "rules-v2", "manifest_id": "m1", "manifest_sha256": "…",
 "cutoff": [{"topic": "air_quality_raw", "topic_epoch": "epoch-1", "partition": 0,
             "start_offset": 0, "end_offset": 100}],
 "files": [{"path": "raw/live/live/air_quality_raw/date=2026-01-03/….parquet",
            "sha256": "…", "record_count": 51, "topic": "air_quality_raw"}],
 "catalog_version": "64bf0ebaf689a3ec", "mapping_version": "…", "window": ["…", "…"],
 "input_sha256": "…",
 "counts": {"batch_hourly_views": 61, "batch_weather_views": 12, "quality_summaries": 44},
 "transport": {"records": 118, "decision": 117, "not_processed:topic": 1}}
```

## Known limitations

- **Batch-only live serving until P4.** A correction after the cutoff stays invisible until
  the next batch, because nothing registers it. `ready` means "as of the cutoff".
- Without P4, rollback works only between generations with equal or greater input.
- Not measured: performance or memory on realistic volume. File checksums are computed one
  after another by the driver. A weather key's vintages share one document.
- Live batch uses rules-v2, which repairs numeric strings that the live stream parser still
  rejects; P4.1 is to unify them.
- The catalog sets only the coverage denominator; it does not exclude mobile sensors.
- rules-v1 and rules-v2 decide PM2.5 identically, so comparison has not been exercised on a
  real PM2.5 rule change.
- `test_batch_spark` is skipped in CI, which installs no pyspark.

## Documentation updated

`batch-serving.md`, `data-contracts.md#mongodb-storage`, and P5's entries in `current-state.md`,
`implementation-plan.md` and `data-quality.md#implementation-map`.

## Next bounded task

Run one experiment generation from a P3-produced archive on the cluster. Then P4: wire
`register_change`/`publish_speed`/`advance_frontier` into the speed jobs and prove
speed/batch parity.
