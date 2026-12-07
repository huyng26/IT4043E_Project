# Quality implementation map

Read [data quality](data-quality.md) for policy and
[data contracts](data-contracts.md) for versioned interfaces. This map connects the
new plan to existing code; it replaces the earlier numbered quality-only roadmap.

## Module map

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
| `dashboard/quality/README.md` | Requirements | React comparison views — P6 |
| `config/quality.example.json` | Disabled example; rules-v1/injector-v2 | Versioned v2 example, still disabled — P2 |

Proposed supporting modules include snapshot export, raw archival and a serving
resolver. Agree exact interfaces before creating them; do not import evaluator
code into runtime processing.

## Existing semantics that tests must preserve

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

## Test ownership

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

## Work order

1. Freeze the snapshot/wrapper contracts in P1.
2. Implement weather decisions and local reference behavior before distributed
   adapters.
3. Extend injector and evaluator independently, using hand-written fault examples.
4. Prove local paired comparisons before Kafka publication.
5. Add archive and distributed speed products with the same rules.
6. Rebuild from committed archives, then expose product/API/ML outputs.

## Agent boundaries

A weather-rule task should not also redesign topic names or the API response.
An injector task must not modify rules just to make its scores pass. A database
task must coordinate new unique keys with every writer. A dashboard task must use
explicitly labeled fixtures until its real endpoints exist.

Use [agent workflow](agent-workflow.md) for the task/handoff template and
[phase plan](implementation-plan.md) for acceptance gates.
