# Quality experiment handoff

## Current status and next task

The PM2.5 experiment runs locally and through the Compose quality profile.
Weather corruption/preprocessing, HDFS batch rebuild, product API/dashboard and
quality-aware forecasting are pending.

The next bounded task is P1's multisource snapshot/wrapper contract, followed by
P2 weather rules and paired runs. Do not begin by treating
`streaming/quality_batch.py` as an implemented batch layer.

## Run the current local experiment

Use Python 3.11+. Keep `config/quality.example.json` disabled. The following creates
an enabled copy under ignored outputs; it does not modify the example:

```sh
mkdir -p data/outputs
python3 - <<'PY'
import json
from pathlib import Path
source = Path("config/quality.example.json")
target = Path("data/outputs/my-quality.json")
config = json.loads(source.read_text())
config["enabled"] = True
with target.open("x") as output:
    json.dump(config, output, indent=2)
    output.write("\n")
PY
```

Choose a frozen **legacy source-envelope JSONL** snapshot for the current builder;
the proposed multisource snapshot rows are not yet supported. Substitute actual
paths for the placeholders:

```sh
python3 -m streaming.quality_replay build --config data/outputs/my-quality.json --snapshot <snapshot.jsonl> --output-dir data/outputs/<new-run>
python3 -m streaming.quality_evaluation run --run-dir data/outputs/<new-run> --snapshot <snapshot.jsonl>
```

If a catalog is available, configure/freeze it with the run and pass
`--catalog <catalog.json>` to evaluation. Without it, baseline-observation
coverage is not proof of real expected-cadence gap detection.

Builders/evaluators refuse to overwrite outputs. Use fresh directories for new
runs. The builder prints the run ID needed by the Spark job.

## Run the current Kafka/Spark experiment

Install collector dependencies in `.venv` for the host publisher/evaluator, as
shown in the root README. Start only experiment dependencies; a live crawler is
unnecessary:

```sh
docker compose --profile quality up -d --wait mongodb kafka
docker compose --profile quality up kafka-init
docker compose --profile quality build quality-spark
.venv/bin/python -m streaming.quality_replay publish --run-dir data/outputs/<new-run>
docker compose --profile quality run --rm quality-spark --run-id <run_id> --available-now
.venv/bin/python -m streaming.quality_evaluation spark-run --run-dir data/outputs/<new-run> --snapshot <snapshot.jsonl> --database urban_air_quality_quality
```

The default quality topic has one-day retention. Use the exact
`quality_replay_raw` topic until the new allowlist is implemented. Never reuse the
live database or checkpoint.

Publishing a run again preserves delivery IDs and creates new Kafka receipts.
`spark-run` uses a fixed result directory and refuses to overwrite it. For a later
publication, use `export --output-dir <fresh-directory>`, then `process-baseline`
and `evaluate` with explicit fresh result paths; inspect each command's `--help`.
Keep the earlier report intact.

## Read results honestly

The local report includes accounting, natural defects, detection, valid-control
false positives, repair correctness, logical invariance, coverage/gaps and
aggregate effects. A null/not-assessed check is not a pass. Local processing does
not measure Kafka latency or restart recovery.

Spark grading adds transport evidence from ACKs and stored receipts/decisions.
Latency includes queueing/trigger effects. It does not automatically test a crash;
a recovery scenario must actually stop and resume the job.

## Historical verification — 2026-11-25

These results were recorded in earlier documentation, not rerun during this
redesign. Local artifacts may be absent on another machine; verify their hashes
before reusing them.

| Run | Recorded result | Limitation |
| --- | --- | --- |
| Synthetic PM2.5 | 72 source records; 76 deliveries published twice; 152 receipts, 76 decisions; local/Spark parity | No weather, HDFS or Kubernetes |
| Real 3,000-envelope sample | 2,996 deliveries; stopped after 745 decisions, resumed to 2,996 without logical duplication | Manual restart; initial sample affected by old source-flag bug |
| Second real publication | p50 9.9 s, p95 16.7 s, max 18.5 s; 2-second trigger, 300 records/batch | Workload-specific, not a general SLA |

The initial real sample predated commit `5bf84c9`: the collector treated
`flagInfo {"hasFlags": false}` as flagged, making its usable-value scores trivial.
Most rows were not PM2.5, and older injector unit eligibility missed real aliases.

Recorded remediation:

- Re-derived 21,477 captured pages into 548,177 envelopes; 6,820 genuinely flagged.
- The matching regenerated 3,000-row sample had 234 usable PM2.5 observations.
- Repaired 541,357 stale **unpublished** outbox rows, retaining provenance and a
  verified backup before the change.
- Added injector-v2 alias support. A regenerated local mixed run reported 46 lost
  sensor-hours explained by faults; a subsequent v2 report recorded precision/
  recall 1.0 for exercised fault types.

Historical paths included `data/outputs/real/`, `data/outputs/e2e/` and
`data/outputs/backups/`. These ignored local artifacts are not a portable release.
A catalog was still owed for the sample; do not describe its gap scores as full
OpenAQ coverage proof.

## Rules to preserve

- Default example remains disabled.
- Processor modules cannot import/read the injector/evaluator manifest.
- Expected outcomes are independently specified, not generated by the same rules
  being graded.
- Stable seeded selection uses SHA-256.
- Invalidating corrections select before filtering; quarantine retracts nothing.
- Same delivery ID/different payload is a conflict.
- Experiment database checks reject live names and live marker collections.
- Preserve rules-v1 and injector-v1/v2 for existing artifacts.
- Add real automated recovery tests; do not claim them from manual historical runs.

See [implementation map](data-quality-implementation.md) for code ownership and
[phase plan](implementation-plan.md) for the new completion gates.
