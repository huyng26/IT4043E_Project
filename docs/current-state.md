# Current implementation

Reviewed against the repository on 2026-12-03; capability map updated on
2026-12-14 after P3, P5 and P6 merged (`7cf352c`). This is an implementation inventory,
not a claim that external services are currently running.

## Capability map

| Area | Existing code | Remaining work |
| --- | --- | --- |
| Collection | `collectors/`: OpenAQ global discovery/latest/detail/history; independent Open-Meteo polling | Bounded profile, real multisource snapshot, coverage proof |
| Snapshot tooling | `collectors/snapshot.py`: strict multisource export/import, file/payload hashes, catalog/mapping and availability provenance | Real bounded inputs, coverage/forecast feasibility, archive-cutoff adapter and wrapper v2 |
| Reliability | Durable jobs, leases, API budgets, captured responses, cursors, ACK-driven outbox | Automated Kubernetes recovery evidence |
| Measurement semantics | `streaming/measurements.py`: observation/revision IDs, unit conversion, revision selection, local hourly means | Catalog eligibility and distributed quality-aware aggregation |
| Live processing | `streaming/processing.py`, `streaming/spark.py`: four source topics, validation, executor-partition Mongo writes | Hourly speed products |
| Serving storage | `database/`: schema v2, immutable revisions, guarded current/latest facts, weather vintages | Coverage products, batch generations, reconciled reads |
| Local quality | `streaming/quality/`, replay and evaluation modules (v1, PM2.5) | — |
| Paired quality (P2, local) | `streaming/quality_paired.py`, `quality/contracts_v2.py`, `rules_v2.py`, `warnings.py`, `paired_run.py`, `quality_paired_evaluation.py` | Real-snapshot run, spike/flatline injection, Kafka/Spark wrapper-v2 dispatch |
| Quality transport | `quality_spark.py`, `database/quality_schema.py`: isolated topic/database, decisions/receipts | Multisource dispatch, archival, distributed aggregation, recovery automation |
| Raw archive (P3) | `streaming/archive.py`: byte-exact Kafka archive, checksums, fenced commits, cutoff export | Run on real HDFS and Kubernetes |
| Batch (P5, synthetic only) | `streaming/quality_batch.py`, `spark_products.py`, `live_batch.py`, `batch_admin.py`: rebuild from an archive cutoff, immutable generations, atomic pointer | Real archive data; speed/batch agreement needs P4 |
| Serving resolver (P5) | `database/serving.py`, `database/products.py`: per-key batch/speed selection, dirty keys, invalidations | Speed side stays empty until P4 writes it |
| API/UI (P6) | `api/` FastAPI routes on the P5 resolver, report builder and opt-in demo; `dashboard/` React views; both images | Real data; experiment station list and quality records need run catalogs; browser tests |
| ML | `ml/quality_features.py` | Placeholder |
| Deployment (P3) | Compose profiles; `deploy/k3s` manifests, Spark-on-K8s image, preflight script (offline-validated only) | Run on K3s: HDFS, executor pods, volumes, recovery |

## Preserve these behaviors

- Select revisions before checking usability. A valid null correction removes an
  earlier usable reading; an unidentifiable malformed record retracts nothing.
- Preserve original payloads, units, periods, timestamps and provenance.
- Expect duplicate transport and retry partial writes safely.
- Keep collector-control state separate from serving facts.
- Keep experiments isolated from live databases and checkpoints.
- Keep evaluator manifests outside processing imports and inputs.
- Preserve weather fetch/model vintages and recorded availability.

## Important gaps

The live PM2.5 parser requires finite numbers or null; experiment rules can repair
strict numeric strings. P2/P4 must integrate an explicit common preprocessing
boundary. Current hourly eligibility requires UTC-aligned one-hour periods but
does not itself enforce stationary-sensor catalog membership.

Accepted does not imply usable. Latest observation does not necessarily mean
latest usable observation. Non-PM2.5 records can be retained without entering
PM2.5 means.

Quality wrapper v1 supports only `air_quality_raw`. The CLI permits a topic
prefix but the dispatcher matches the exact `quality_replay_raw` topic; adding
topics needs coordinated validation and dispatch changes.

Snapshot v1 accepts both `air_quality_raw` and `weather_raw` as validated frozen
baseline inputs. Its byte-level row wrapper preserves exact envelope/key bytes;
source hashes are required at export/import. This is separate from the quality
wrapper version and does not implement weather cleaning. The pure weather source
validator lives in `streaming/source_contracts.py` and remains available from
`streaming.processing`; its live behavior is unchanged.

Source envelope v1, serving MongoDB schema v2 and quality wrapper/schema v1 are
different version domains. Quality Spark stores decisions and receipts, not a
completed hourly speed product. The API reads products through the P5 resolver;
live serving is batch-only until P4. The ML module is a placeholder.

Most service behavior is unit-tested using fakes. Do not claim a real integration
suite merely because documentation mentions an environment toggle.

## Evidence and working-tree boundary

Verification for the P1.3/P1.4 snapshot slice on 2026-12-03:

- `.venv/bin/python -m unittest discover -s tests -v`: 207 tests passed, no skips.
- Minimal `python3` suite: 175 discovered, 158 passed, 17 optional-dependency skips.
- Two independent synthetic exports were byte-identical; pinned-ID verification
  and the original strict replay passed.

See the [snapshot handoff](evidence/p1-snapshot-handoff.md) for commands, hashes,
tested commit, limitations and the next bounded task. No real-service or source
API integration was run for this feature.

Verification during this documentation update on 2026-12-02:

- `.venv/bin/python -m unittest discover -s tests -v`: 179 tests passed, no skips.
- `python3 -m streaming.replay data/sample_measurements.jsonl`: 10 parsed inputs,
  8 unique revisions, 2 duplicate deliveries, 7 current observations and 3 usable
  observations; hourly means were 42, 35 and 0 µg/m³.

An earlier minimal system-Python run discovered 147 tests with 17 skipped. These
are environment-specific observations, not fixed expected counts. Record command,
interpreter, commit and skips for every new verification. No live-source or cloud
integration was rerun as part of this documentation update.

Historical Compose experiments are described in
[quality experiment runbook](data-quality.md#running-the-experiments); they do not prove Kubernetes, weather
quality, HDFS, batch reconciliation or forecasting.

The previous 2026-12-02 documentation update recorded pre-existing deletions of
`tests/.gitkeep` and `tests/test_replay.py`. The working tree at the start of the
2026-12-03 baseline was clean; this feature does not restore those old files.

New synthetic snapshot fixtures are in `tests/fixtures/snapshot/`; they are not
source-history evidence. P0 baseline evidence was recorded on the separate
`chore/p0-baseline-contracts` branch (`888117f`). This feature branch starts from
the same main commit independently; neither branch has been merged.

Verification for the local P2 paired-quality slice on 2026-12-04: 214 tests
OK with 17 optional-dependency skips (Python 3.13 and 3.12, no extras); 246 tests
OK with no skips (Python 3.12 venv with `.[collectors]`); strict replay exit 0.
Only synthetic snapshots were used. See the
[P2 handoff](evidence/p2-paired-quality-handoff.md).

Verification for the P5 batch/serving code on 2026-12-07: synthetic archives only,
local[2] Spark and a disposable MongoDB. See the
[P5 handoff](evidence/p5-batch-serving-handoff.md). The P5 gate stays open.

Next: P1.1 bounded acquisition, P1.2/P1.6 coverage and forecast feasibility, then
P1.5 wrapper-v2 dispatch and the paired-quality work in P2 of the
[phase plan](implementation-plan.md). The full P1 gate remains open.
