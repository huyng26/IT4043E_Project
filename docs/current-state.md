# Current implementation

Reviewed against the repository on 2026-12-03; capability map updated on
2026-12-17 after P3.2 infra, P4 speed layer, P4.6 Spark demos, P7 forecasting,
P8.2 benchmarks, and P9 GraphFrames merged (`ec3098c`). This is an
implementation inventory, not a claim that external services or cluster jobs
have run on Azure yet.

## Capability map

| Area | Existing code | Remaining work |
| --- | --- | --- |
| Collection | `collectors/`: OpenAQ global collection, independent Open-Meteo polling, and opt-in bounded PM2.5 history with mapped weather (P1.1) | VM validation, real multisource snapshot and coverage (P1.2) |
| Snapshot tooling | `collectors/snapshot.py`: strict multisource export/import, file/payload hashes, catalog/mapping and availability provenance; offline PM2.5 cadence and weather availability report | Real bounded inputs, measured coverage, forecast split feasibility, archive-cutoff adapter |
| Reliability | Durable jobs, leases, API budgets, captured responses, cursors, ACK-driven outbox | Automated Kubernetes recovery evidence |
| Measurement semantics | `streaming/measurements.py`: observation/revision IDs, unit conversion, revision selection, local hourly means | Catalog eligibility on real data |
| Live & experiment speed (P4) | `streaming/speed.py`, `streaming/speed_core.py`, `streaming/run_admin.py`, `database/speed.py`: hourly PM2.5 + weather speed products, `speed_batches` metrics, `experiment_runs` & catalog registration, `deploy/k3s/spark-speed.yaml`, `deploy/k3s/jobs/speed-experiment/` | Run Spark tests and live/experiment jobs on K3s |
| Diagnostic Spark demos (P4.6) | `streaming/demos/` (`output_modes`, `watermark`, `stateful`, `udfs`, `custom_agg`, `advanced_agg`), `deploy/k3s/jobs/spark-demos/` | Run Spark tests and jobs on K3s; collect evidence bundles |
| Serving storage | `database/`: schema v2, immutable revisions, guarded current/latest facts, weather vintages, product/speed/forecast validators & indexes | Real-cluster validation |
| Local quality | `streaming/quality/`, replay and evaluation modules (v1, PM2.5) | — |
| Paired quality (P2, local) | `streaming/quality_paired.py` (`injector-v3-multisource`, plus `injector-v4-multisource` with `spike`/`flatline` group scenarios), `quality/contracts_v2.py` (`EXPERIMENT_TOPICS` exact allowlist), `rules_v2.py`, `warnings.py`, `paired_run.py`, `quality_paired_evaluation.py` | Real-snapshot run |
| Quality transport | `quality_spark.py`, `streaming/speed.py` (wrapper-v2 exact allowlist), `database/quality_schema.py`: isolated topics/database, decisions/receipts/products | Run end-to-end on real K3s Kafka/MongoDB |
| Raw archive (P3) | `streaming/archive.py`: byte-exact Kafka archive, checksums, fenced commits, cutoff export | Run on real HDFS and Kubernetes |
| Batch (P5, synthetic only) | `streaming/quality_batch.py`, `spark_products.py`, `live_batch.py`, `batch_admin.py`: rebuild from an archive cutoff, immutable generations, atomic pointer | Real archive data; cluster speed/batch agreement proof |
| Serving resolver (P5) | `database/serving.py`, `database/products.py`: per-key batch/speed selection, dirty keys, invalidations; speed writer wired in `streaming/speed_core.py` | Run reconciled batch + speed on K3s |
| API/UI (P6) | `api/` FastAPI routes on the P5 resolver, report builder and opt-in demo; React monitoring, comparison, quality and Forecast views with a 24-hour chart and held-out model metrics pane; Monitoring and Forecast share a paginated station catalog | Real data; browser checks on live/experiment cluster output |
| Forecasting (P7) | `ml/` (`quality_features.py`, `features.py`, `train.py`, `predict.py`, `robustness.py`, `common.py`), `database/forecasts.py`, `deploy/k3s/jobs/ml/` | Run Spark tests on Node A; evaluate on genuine multi-week P1 history |
| Benchmarks & station graph (P8.2, P9) | `bench/` (`generate.py`, `run.py`, `report.py`, `graph.py`), `deploy/k3s/jobs/bench/`, `deploy/k3s/jobs/graph/` | Run Spark/GraphFrames tests and 100k/1M workloads on K3s |
| Deployment & monitoring (P3.2) | Compose profiles; Azure scripts, K3s manifests and Spark History Server; optional Grafana replica readiness and lag from the live speed checkpoint; health and evidence scripts; single-node overlay | Validate workloads and monitoring on K3s |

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

Speed and batch products share [`decide_record`](../streaming/products.py#L104).
The separate live source projection requires finite PM2.5 numbers or null.
It can reject a numeric string that the product rules repair. Count projection
rejections separately from product decisions. Current hourly eligibility requires UTC-aligned one-hour periods but
does not itself enforce stationary-sensor catalog membership.

Accepted does not imply usable. Latest observation does not necessarily mean
latest usable observation. Non-PM2.5 records can be retained without entering
PM2.5 means.

Quality wrapper v1 supports only `air_quality_raw`. The earlier CLI topic-prefix vs.
dispatcher mismatch is resolved: `streaming/quality/contracts_v2.py` (`EXPERIMENT_TOPICS`)
defines one exact topic allowlist shared by `streaming/quality_replay.py`,
`streaming/quality_spark.py`, `streaming/speed.py`, and `deploy/k3s/config/create-topics.sh`.

Snapshot v1 accepts both `air_quality_raw` and `weather_raw` as validated frozen
baseline inputs. Its byte-level row wrapper preserves exact envelope/key bytes;
source hashes are required at export/import. This is separate from the quality
wrapper version and does not implement weather cleaning. The pure weather source
validator lives in `streaming/source_contracts.py` and remains available from
`streaming.processing`; its live behavior is unchanged.

Source envelope v1, serving MongoDB schema v2, quality wrapper/schema v1, product schema v1,
speed schema v1, and forecast schema v1 are distinct version domains. The new pre-VM branches
(P3.2 infra, P4 speed layer, P4.6 Spark demos, P7 forecasting, P8.2 benchmarks, P9 GraphFrames)
passed GitHub Actions pure-Python/collector/API/dashboard CI on merge (`ec3098c`), while Spark,
GraphFrames, Docker image builds, Azure scripts, and K3s manifests have **not** yet been
executed on a cluster.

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

Next for P1: run the bounded profile on the VM, freeze the real-source inputs,
and measure coverage and forecast feasibility (P1.2/P1.6). The full P1 gate
remains open. See the [phase plan](implementation-plan.md).
