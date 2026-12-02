# Current implementation

Reviewed against the repository on 2026-12-02. This is an implementation inventory,
not a claim that external services are currently running.

## Capability map

| Area | Existing code | Remaining work |
| --- | --- | --- |
| Collection | `collectors/`: OpenAQ global discovery/latest/detail/history; independent Open-Meteo polling | Bounded profile, multisource snapshot, coverage proof |
| Reliability | Durable jobs, leases, API budgets, captured responses, cursors, ACK-driven outbox | Automated Kubernetes recovery evidence |
| Measurement semantics | `streaming/measurements.py`: observation/revision IDs, unit conversion, revision selection, local hourly means | Catalog eligibility and distributed quality-aware aggregation |
| Live processing | `streaming/processing.py`, `streaming/spark.py`: four source topics, validation, executor-partition Mongo writes | HDFS archive and hourly speed products |
| Serving storage | `database/`: schema v2, immutable revisions, guarded current/latest facts, weather vintages | Coverage products, batch generations, reconciled reads |
| Local quality | `streaming/quality/`, replay and evaluation modules | PM2.5 only; add weather, paired-run metadata and anomaly warnings |
| Quality transport | `quality_spark.py`, `database/quality_schema.py`: isolated topic/database, decisions/receipts | Multisource dispatch, archival, distributed aggregation, recovery automation |
| Batch | `streaming/quality_batch.py` | Placeholder, raises `NotImplementedError` |
| API/ML/UI | `api/quality.py`, `ml/quality_features.py`, dashboard notes | Product implementation pending |
| Deployment | Compose profiles with local Spark | K3s, HDFS, real Spark executor pods and persistent volumes |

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

Source envelope v1, serving MongoDB schema v2 and quality wrapper/schema v1 are
different version domains. Quality Spark stores decisions and receipts, not a
completed hourly speed product. API and ML placeholders are not runnable product
services in the current package configuration.

Most service behavior is unit-tested using fakes. Do not claim a real integration
suite merely because documentation mentions an environment toggle.

## Evidence and working-tree boundary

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
[quality handoff](quality-handoff.md); they do not prove Kubernetes, weather
quality, HDFS, batch reconciliation or forecasting.

Before this documentation work, `tests/.gitkeep` and `tests/test_replay.py` were
already deleted in the working tree. They are unrelated changes and are preserved.

Next: execute P0, then the frozen multisource contract and paired-quality work in
P1/P2 of the [phase plan](implementation-plan.md).
