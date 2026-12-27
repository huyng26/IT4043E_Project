# Data quality and controlled noise

**Current:** PM2.5 local/Compose experiment with rules-v1 and injector-v1/v2;
local paired PM2.5 + weather experiment with rules-v2, injector-v3-multisource,
injector-v4-multisource (adds `spike`/`flatline` group scenarios)
and warnings-v1 on synthetic snapshots ([P2 handoff](evidence/p2-paired-quality-handoff.md)).
Runnable commands are in [running the experiments](#running-the-experiments).
**Target:** paired normal/noisy PM2.5 + weather experiments, shared speed/batch
preprocessing and measured downstream effects.

## Experiment protocol

1. Freeze source bytes, catalog, mappings and provenance.
2. Profile natural defects without changing the snapshot.
3. Build normal and noisy runs from that same snapshot. Normal preserves candidate
   payloads; noisy applies deterministic, versioned mutations.
4. Publish separate experiment streams. Archive the actual delivered bytes.
5. Process both modes with the same rules, separately from live data.
6. Evaluate against private mutation metadata and the normal reference outcomes.
7. Compare quality, coverage, aggregates and forecasting on matched keys/windows.

The normal input is a control, not absolute truth. Report natural source defects
separately from injected defects. An omitted gap has no delivered record to flag;
assess it against the frozen expected schedule.

Use stable SHA-256-based selection, never Python's process-dependent `hash()`.
Record seed, selected fraction, eligible candidates, emitted counts, configuration,
snapshot/catalog hashes, injector/rule/code versions and sampling window.

## Shared preprocessing order

1. Validate transport wrapper and raw checksum.
2. Decode/parse candidate bytes; reject malformed structure without losing raw input.
3. Validate required identity, timezone and chronological fields.
4. Apply explicitly allowed representation repairs and record each action.
5. Check semantic identity/hash integrity according to the contract.
6. Attach source flags, physical validity and supported-period/unit flags.
7. Persist decisions and resolve observation revisions.
8. Evaluate usability of the winning revision, per weather variable when possible.
9. Recompute affected hourly products and coverage.
10. Attach history-based warnings without automatically replacing observed values.

The final implementation may combine passes, but these semantic dependencies must
remain. Validation failures cannot be used to guess identities and retract data.

## Fault matrix

| Fault | PM2.5 | Weather | Expected treatment |
| --- | --- | --- | --- |
| Duplicate transport | Same event delivered again | Same vintage delivered again | Deduplicate logical facts; retain receipts |
| Numeric string | Finite JSON-number string | Per-variable string | Parse only strict grammar; record repair |
| Supported unit variant | ug/m3 aliases, mg/m3 | Defined temperature/wind/pressure conversions | Deterministic conversion with lineage |
| Equivalent timezone | Same instant with offset | Valid/availability timestamps | Normalize UTC, preserve meaning |
| Missing/null value | Identifiable null observation | One or several missing variables | Retain missingness; exclude affected values |
| Impossible value | Negative PM2.5 | RH outside 0–100, negative wind/precipitation | Flag unusable, do not clamp |
| Unsupported unit | Unknown concentration unit | Unknown unit for a variable | Preserve raw value; affected variable unusable |
| Malformed payload | Invalid JSON/UTF-8/structure | Same | Quarantine; no trusted identity |
| Integrity mismatch | Changed bytes with stale semantic hash | Same | Quarantine; no silent hash repair |
| Delay/out-of-order | Late period or correction | Late vintage/availability | Preserve event time; recompute affected keys |
| Missing interval | Omit all deliveries for a selected interval | Omit mapped weather interval | Coverage loss, not fabricated values |
| Invalidating correction | New null/flagged revision | New vintage with unusable variables | Do not revive older values under the same selection policy |
| Flatline/spike | Suspicious sequence | Suspicious variable sequence | Warning, not guaranteed repair or automatic exclusion |

Existing v1/v2 injector supports nine row fault types and PM2.5 missing-interval/
correction-to-null groups. Integrity, weather and statistical scenarios above are
target work, not existing commands. Flatline input is currently rejected.

Start with single-fault fixtures, then mixed profiles. Proposed 5%, 15%, 30%
selected-input fractions are experiment presets, not real-world noise estimates.
Group faults and duplicate emissions alter the final corrupted fraction; report
both selected and effective fractions and ineligible selections.

## Deterministic policy

PM2.5 canonical unit is µg/m³. Zero is valid; negative values are unusable. Only
UTC-aligned one-hour periods from eligible stationary sensors enter initial hourly
means. A high but plausible concentration is not automatically an error.

Target weather units and allowed conversions:

| Variable | Canonical unit | Allowed explicit conversions | Physical validity |
| --- | --- | --- | --- |
| Temperature | °C | °F: (x−32)×5/9; K: x−273.15 | Negative °C is valid; below absolute zero invalid |
| Relative humidity | % | Explicit fraction unit ×100 | 0–100 inclusive |
| Surface pressure | hPa | Pa ÷100; kPa ×10 | Must be positive |
| Wind speed | m/s | km/h ÷3.6 | Must be nonnegative |
| Wind direction | degrees | Defined aliases; 360 maps to 0 | 0–360 input; negative/out-of-range invalid |
| Precipitation | mm | Explicit cm ×10 | Must be nonnegative |

Do not guess units from magnitude. Unlisted aliases/conversions require a rules
version update and tests. Null is not zero, bool is not a number, and NaN/infinity
are not usable values. Numeric-string repair accepts finite strict JSON-number
grammar with surrounding whitespace, not locale commas or ad hoc expressions.

Physical plausibility warnings beyond these bounds need documented, configurable
thresholds learned from training/available history. They must not erase legitimate
extremes. A bad humidity value must not erase an otherwise valid temperature if
the row's shared identity and timestamps are trustworthy.

## Corrections, gaps and coverage

Resolve revisions before filtering. If a later identifiable PM2.5 correction is
null, the earlier positive value is removed from the mean. A malformed record
cannot do this because its identity is untrusted.

Expected sensor-hours come from the frozen catalog, cadence and active bounds.
Coverage = usable expected sensor-hours / expected sensor-hours. If expectation is
unknown or denominator is zero, return null with a reason. Never infer full
coverage from only rows that arrived. Distinguish sensor coverage, station-hour
availability and per-variable weather coverage.

A weather correction changes a vintage. Product queries choose the newest
eligible vintage at their declared availability cutoff, including unusable values;
falling back to an earlier vintage needs a separately declared imputation policy.

Do not interpolate measured PM2.5/weather products. ML may use train-fitted
imputation with missingness indicators, but it must not rewrite observations.

## Statistical warnings

For flatlines/spikes, specify minimum history, valid sample count, window length,
threshold version and ordering. Only prior available observations can form a
reference window. Return insufficient-history status instead of a fabricated score.

A controlled spike may resemble a real pollution episode. Evaluate warning
detection and valid-control false positives separately; do not promise perfect
detection or claim a warning corrected the value.

## Evaluation outputs

Report per-domain and per-variable counts, detection precision/recall where labels
are meaningful, repair accuracy, valid-control false positives, duplicate collapse,
lost coverage, correction effects and hourly error versus normal reference.

Assess deterministic repairs to numeric tolerance 1e-9 unless a tested conversion
requires a documented tolerance. Destructive faults should reduce coverage, not
appear as successful reconstruction. Report null/not-assessable with a reason for
empty denominators or scenarios with no eligible candidates.

Transport metrics include published ACK coverage, distinct receipts/decisions,
redelivery, latency and recovery. Quality success does not prove transport success.
Forecast robustness uses untouched normal reference targets; see
[forecasting](forecasting.md).

## Access and reproducibility

Processor containers receive only replay input and legitimate frozen context.
Evaluator-only manifests include original values, mutation labels and expected
outcomes and live outside processor mounts/credentials. A code import check alone
is insufficient; verify job arguments and volume/access boundaries too.

Save configuration, checksums, reports and version lineage. Keep legacy runs
immutable. A new rule version reprocesses archived candidates into new output
namespaces, then compares results before any serving promotion.

## Implementation map

This map connects the policy above to existing code. Versioned interfaces are in
[data contracts](data-contracts.md).

### Module map

| Module | Current responsibility | Required change / phase |
| --- | --- | --- |
| `streaming/quality/contracts.py` | Strict wrapper/decision/manifest v1 | v2 multisource fields, paired IDs, compatibility fixtures — P1/P2 |
| `streaming/quality/rules.py` | PM2.5 rules-v1, repairs, current decision selection | rules-v2 weather/per-variable policy; preserve v1 — P2 |
| `streaming/quality/profiling.py` | Snapshot profiling | Multisource/per-variable/availability profiling — P1/P2 |
| `streaming/quality/coverage.py` | Catalog-aware sensor-hour coverage | Weather coverage and explicit unknown denominators — P2/P4 |
| `streaming/quality/local_run.py` | Manifest-free baseline/replay decisions | Both-domain reference results — P2 |
| `streaming/quality_replay.py` | Seeded v1/v2 PM2.5 faults, groups, publication | Paired multisource builder and new injector version — P2 |
| `streaming/quality_evaluation.py` | Independent local/transport grading | Matched normal/noisy/weather metrics, later batch/ML evidence — P2/P5/P7 |
| `streaming/quality/dispatcher.py` | Exact topic/wrapper validation, isolated writes | Coordinated new allowlist, v2 dispatch, rule selection — P1/P4 |
| `streaming/quality_spark.py` | Experiment decisions/receipts in Spark | Shared distributed quality products and resources — P4 |
| `database/quality_schema.py` | Quality v1 collections and live DB guard | Versioned decision/product additions — P2/P4/P5 |
| `streaming/quality_batch.py` | Implemented, synthetic input only | Real archive run — P5 gate; see [batch/serving](batch-serving.md) |
| `api/quality.py` | Placeholder | Bounded quality/comparison API — P6 |
| `ml/quality_features.py` | Placeholder | Availability-aware quality features — P7 |
| `dashboard/src/views/Quality.tsx` | React quality and comparison views | Implemented in P6; see [API and dashboard](api-dashboard.md) |
| `config/quality.example.json` | Disabled example; rules-v1/injector-v2 | Versioned v2 example, still disabled — P2 |

Proposed supporting modules include snapshot export, raw archival and a serving
resolver. Agree exact interfaces before creating them; do not import evaluator
code into runtime processing.

### Existing semantics that tests must preserve

- `evaluate_payload` currently supports only `air_quality_raw`.
- Numeric strings use strict JSON numeric grammar and retain semantic hash parity.
- Absent identity hashes are accepted in some legacy local fixtures; live source
  envelopes require them. Target production snapshots require identities, with
  legacy leniency confined to explicit compatibility handling.
- Non-PM2.5 observations are accepted with `unsupported_pollutant`, never usable.
- Quarantined decisions have no trusted identity.
- Revision selection precedes usability filtering.
- v1 unit faults start from `ug/m3`; injector-v2 also handles real µg/m³ aliases.
  Missing injector version selects v1 for compatibility.
- Missing-interval groups reserve all deliveries of the selected sensor/hour.
- Same run/config/snapshot/code yields stable replay bytes.
- Decisions are insert-once by run/delivery/rule; receipts represent transport.

### Test ownership

| Existing test area | Extend with |
| --- | --- |
| Quality contracts | v1/v2 compatibility, both topics, unknown fields, bytes and mode mismatch |
| Rules | Weather units/bounds, partial usability, flags, availability and integrity |
| Replay/scenarios | Both-domain faults, deterministic pair generation, grouped gaps/corrections |
| Coverage | Missing catalog, activity bounds, per-variable expected hours |
| Evaluation | Independent expected results, false positives, null metrics, deliberate evaluator mutations |
| Transport | Topic allowlists, other-run isolation, conflicting redelivery and partial write retry |
| Pipeline contracts | Live/shared-rule integration without weakening envelope integrity |
| New integration harness | Real Kafka/Spark/HDFS/Mongo recovery and cutoff correctness |

Tests must distinguish unit fakes from actual services. Existing recorded manual
restarts do not constitute an automated recovery test.

### Work order

1. Freeze the snapshot/wrapper contracts in P1.
2. Implement weather decisions and local reference behavior before distributed
   adapters.
3. Extend injector and evaluator independently, using hand-written fault examples.
4. Prove local paired comparisons before Kafka publication.
5. Add archive and distributed speed products with the same rules.
6. Rebuild from committed archives, then expose product/API/ML outputs.

### Agent boundaries

A weather-rule task should not also redesign topic names or the API response.
An injector task must not modify rules just to make its scores pass. A database
task must coordinate new unique keys with every writer. A dashboard task must use
explicitly labeled fixtures until its real endpoints exist.

Use [agent workflow](agent-workflow.md) for the task/handoff template and
[phase plan](implementation-plan.md) for acceptance gates.

## Running the experiments

### Current status and next task

The PM2.5 experiment runs locally and through the Compose quality profile. The
paired PM2.5 + weather experiment (P2) runs locally on synthetic snapshots; see the
[P2 handoff](evidence/p2-paired-quality-handoff.md). The batch rebuild (P5) and
API/dashboard (P6) exist but have only run on synthetic data. Still pending: a run
on a real frozen snapshot, wrapper-v2 Kafka/Spark dispatch (P4.1) and
quality-aware forecasting (P7).

The commands below are for the original PM2.5 experiment.

### Run the current local experiment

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

### Run the current Kafka/Spark experiment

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

### Read results honestly

The local report includes accounting, natural defects, detection, valid-control
false positives, repair correctness, logical invariance, coverage/gaps and
aggregate effects. A null/not-assessed check is not a pass. Local processing does
not measure Kafka latency or restart recovery.

Spark grading adds transport evidence from ACKs and stored receipts/decisions.
Latency includes queueing/trigger effects. It does not automatically test a crash;
a recovery scenario must actually stop and resume the job.

### Historical verification — 2026-11-25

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

### Rules to preserve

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

See the [implementation map](#implementation-map) for code ownership and the
[phase plan](implementation-plan.md) for completion gates.
