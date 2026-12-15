# Phased implementation plan

**Status: implementation backlog, not a claim of completed phases.**
P0–P8 are required; P9 is optional. Existing code is reused where its behavior
matches the gates below. The two-week Azure window is an operating/demo window,
not an assumed development deadline. Team size and delivery date remain unspecified.

## Dependency map

```mermaid
flowchart LR
  P0[Baseline and contracts] --> P1[Bounded data and frozen snapshot]
  P1 --> P2[Both-domain noise and shared rules]
  P0 --> P3[Kubernetes and raw archive]
  P1 --> P3
  P2 --> P4[Distributed speed products]
  P3 --> P4
  P4 --> P5[Batch and serving consistency]
  P5 --> P6[API and comparison dashboard]
  P5 --> P7[Forecasting and robustness]
  P6 --> P8[Integrated assessment and operations]
  P7 --> P8
  P8 --> P9[Optional graph analysis]
```

API contract/mock work can start before P5; it cannot pass integration acceptance
until reconciliation works. Forecast feasibility/data acquisition starts in P1;
training completion waits for stable features. Infrastructure preparation can
overlap P2 after P1 contracts are frozen. Shared-file/interface edits need one
designated owner; overlap is not permission to merge incompatible changes.

## Phase summary

| Phase | Deliverable | Main code surface | Completion evidence |
| --- | --- | --- | --- |
| P0 | Reproducible baseline and contract ledger | Existing tests/config/docs | Baseline report and unresolved assumptions |
| P1 | Bounded real PM2.5 + weather snapshot | `collectors/`, new snapshot tooling | Checksums, catalog, coverage and availability report |
| P2 | Paired multisource quality experiment | `streaming/quality/`, replay/evaluator | Both-domain faults, controls and reproducibility |
| P3 | Persistent K3s stack and raw archive | New `deploy/`, archive module, integration harness | Real pods, storage, archive/restart proof |
| P4 | Shared distributed speed processing | Spark, quality dispatcher, database | Local/Spark parity, idempotent hourly products |
| P5 | Batch generations and safe serving | Batch module, schema, resolver | Cutoff/recovery/correction consistency |
| P6 | Product API and comparison dashboard | `api/`, `dashboard/` | Contract tests and end-to-end workflows |
| P7 | PM2.5 forecast and robustness analysis | `ml/`, Spark jobs, model storage | Chronological metrics and leakage checks |
| P8 | Reproducible assessment release | Runbooks, benchmarks, evidence | Full demo, recovery and cost evidence |
| P9 | Optional station graph | New graph job/output | Graph computation with meaningful interpretation |

Paths marked **new/proposed** below do not exist yet. A task author may adjust a
path before coding, but must update this plan and the owner contract.

## P0 — Baseline and shared contract freeze

**Inputs:** current repository and this documentation. No cloud required.

Tasks:

- **P0.1:** Record commit, working-tree changes, Python/dependency versions and
  existing replay/test results. Separate skipped, fake-service and real-service
  tests. Preserve unrelated work.
- **P0.2:** Inventory existing source envelope v1, MongoDB v2, quality wrapper v1,
  rules-v1 and injector-v1/v2. Save representative fixtures and current CLI help.
- **P0.3:** Review [data contracts](data-contracts.md) and
  [batch/serving](batch-serving.md); name owners for snapshot format, wrapper v2,
  rule v2, aggregate identity and API response schema.
- **P0.4:** Make an evidence index with commit/config/hash fields. Identify missing
  real source files rather than assuming historical local artifacts are available.

**Acceptance:** baseline runs are reproducible; each changed shared contract has
an owner/version/compatibility decision; no existing behavior is relabeled as
weather support or batch processing.

**Handoff:** baseline report, dependency list, fixture inventory and open decisions.
**Boundary:** no infrastructure rollout or application rewrite in this phase.

## P1 — Bounded collection and frozen multisource data

**Implementation progress:** `collectors/snapshot.py` implements the local
P1.3/P1.4 export/import slice with synthetic both-domain contract fixtures.
It consumes frozen outbox objects/captured envelope bytes and validates hashes,
catalog/mapping completeness and availability provenance. No real-data snapshot,
bounded collector profile, measured coverage, archive-cutoff adapter or wrapper v2
is claimed. See [collection guide](collectors.md#frozen-multisource-snapshots--p13p14)
for tested commands. P1 acceptance remains pending those gates.

**Depends on:** P0. **Reuse:** adapters, jobs, outbox, captured-response recovery,
catalog, source storage and regeneration tooling.

Tasks:

- **P1.1:** Add a validated bounded collection profile alongside existing global
  scope. Select source-qualified station/sensor IDs, stationary eligibility,
  PM2.5 period/unit policy, history window and weather mappings. Reject silent
  truncation; report selected/excluded/backlogged sources.
- **P1.2:** Produce a cadence/coverage report from actual periods and catalog
  activity bounds. Assess 20–50 stations and 30 days initially; reduce scope
  explicitly when sources cannot supply this. Preserve missing hours.
- **P1.3:** Implement a snapshot exporter (proposed
  `collectors/snapshot.py`) using the versioned multisource row contract. Freeze
  air-quality and weather envelopes, catalog, mappings, collection window,
  availability assumptions and content hashes.
- **P1.4:** Support captured/outbox export before HDFS exists; later use the same
  format from an archive cutoff. Record absent Kafka coordinates honestly.
  Never rerun live APIs to reconstruct a supposedly identical snapshot.
- **P1.5:** Implement wrapper v2 parsing/serialization and exact experiment topic
  allowlists together. Preserve v1 fixtures and `quality_replay_raw` compatibility.
  Define stable paired comparison IDs and distinct normal/noisy run IDs.
- **P1.6:** Assess forecast feasibility early: usable PM2.5 history, weather
  availability, train/validation/test boundaries and viable station coverage.
  Historical weather fetched today must be labeled retrospective.

**Acceptance:** export is deterministic for fixed inputs; checksums detect edits;
both source domains and catalog/mapping versions exist; invalid source hashes are
not silently repaired by export; availability provenance is visible; the
bounded/global configurations are independently testable.

**Tests:** export/import round trip, empty source domain, partial catalog, duplicate
outbox records, wrong hash, coordinate-free capture export, deterministic ordering,
old wrapper compatibility and unknown-topic rejection.

**Handoff:** immutable snapshot manifest, coverage/availability report, example
v2 fixtures, selected scope and forecast feasibility decision.
**Rollback:** retain old export fixtures and global collector behavior.

## P2 — Noise and shared preprocessing for both domains

**Implementation progress:** a local slice of P2.1–P2.7 (plus the P1.5 wrapper
v2 it needs) exists on synthetic snapshots: `streaming/quality_paired.py`,
`rules-v2`, `injector-v3-multisource`, `warnings-v1` and the paired evaluator.
See the [P2 handoff](evidence/p2-paired-quality-handoff.md). The P2 gate stays
open until it runs on a real frozen P1 snapshot.

**Depends on:** P1. **Reuse:** seeded PM2.5 injector, coverage arithmetic, rules,
local runner, independent evaluator and anti-label-leak tests.

Tasks:

- **P2.1:** Add a paired-run builder: normal copies snapshot payloads; noisy applies
  versioned mutations. Both use the same rules, snapshot and evaluation window.
  Keep `config/quality.example.json` disabled by default.
- **P2.2:** Introduce rules-v2 and an explicitly versioned multisource injector.
  Preserve rules-v1/injector-v1/v2 reproduction. Extend decisions with domain,
  per-variable weather usability, canonical values and transformation lineage.
- **P2.3:** Implement both-domain representation faults: duplicate transport,
  numeric strings, supported units and equivalent timezone encodings. Specify
  candidate identity/hash handling before injection.
- **P2.4:** Implement missing/null, impossible values, malformed payloads,
  unsupported units, delayed/out-of-order delivery, grouped gaps and invalidating
  corrections for both domains. Zero is valid where physically meaningful.
- **P2.5:** Add configurable flatline/spike warnings using only available history.
  Warnings do not automatically discard plausible extreme pollution. Keep these
  separate from deterministic repair claims.
- **P2.6:** Extend profiling and evaluator metrics: per-domain/per-variable
  detection, repair accuracy, control false positives, coverage loss and aggregate
  error. Add isolated faults before mixed 5/15/30% experiment presets.
- **P2.7:** Give processors access only to candidate inputs and frozen legitimate
  context. Keep mutation labels/original answers evaluator-only.

**Acceptance:** both PM2.5 and weather faults are exercised; same snapshot/config/
seed/version yields identical replay bytes; no-op control remains semantically
equivalent; all deterministic repairs match independent expected values;
destructive faults remain missing or unusable; zero-denominator metrics are null
with an explanation.

**Tests:** boundary values, partial weather rows, genuine source flags, missing
catalog, correction-to-null, delayed revision, bad identity/hash, mutation tests
for the evaluator and import/access checks preventing manifest leakage.

**Handoff:** rules/fault compatibility matrix, local paired-run report, fixtures
and changed contract versions. **Boundary:** no claim of distributed correctness.

## P3 — Kubernetes, durable services and immutable archive

**Depends on:** P0/P1 contracts. P2 can proceed independently after interfaces freeze.

**Status (2026-12-17):** code, scripts, and manifests for P3.1–P3.6 (including Azure
provisioning, VM bootstrap, Spark History Server, optional monitoring, evidence/health
scripts, and single-node rehearsal in `deploy/local/README.md`) are implemented; monitoring
headroom numbers (P3.7) are in `docs/deployment.md#initial-cluster-resource-envelope`.
The gate remains **open**: nothing has run on Azure or Kubernetes yet. See the
[P3 archive handoff](evidence/p3-k3s-archive-handoff.md) and
[P3.2 infra handoff](evidence/p3-2-infra-handoff.md).

Tasks:

- **P3.1:** Prepare proposed `deploy/k3s/` manifests, images, namespace/service
  accounts, secrets templates, resource requests/limits, readiness checks and
  persistent volume layouts. Pin tested image versions/digests.
- **P3.2:** Validate on a local Kubernetes environment first where feasible.
  Provision Azure only after a separate authorized deployment step and verified
  regional quote/quota. Apply the USD 80 cost plan and operating schedule.
- **P3.3:** Deploy Kafka, MongoDB, one NameNode/two DataNodes with replication 2
  across nodes. Initialize topics/schema idempotently. No public data-service ports.
- **P3.4:** Run Spark driver and at least two executor pods, with one executor on
  each node during the distribution demonstration. Record actual tasks/executors;
  a `local[2]` JVM does not satisfy this gate.
- **P3.5:** Implement a raw archiver (proposed `streaming/archive.py`) for source
  and experiment topics, preserving bytes/keys/headers/coordinates even if invalid.
  Write checksummed files and publish contiguous committed ranges through a manifest.
- **P3.6:** Build a real-service integration harness with explicit setup, isolated
  fixtures, teardown and skip reasons. Add archive crash/restart tests before
  declaring HDFS a recovery source.
- **P3.7:** Measure idle/peak CPU, RAM, disk and Kafka lag; set safe retention and
  batch concurrency. Save preflight, stop/start and deallocation evidence.

**Acceptance:** services survive planned restarts with data intact; raw input can
be replayed byte-for-byte; archive cutoffs never skip unfinished ranges; duplicate
files/records are harmless by broker-coordinate identity; two-node executor and
HDFS placement evidence exists.

**Crash cases:** before file close, after file rename but before manifest commit,
after commit before checkpoint; corrupt checksum; missing Kafka range; lost node.
A gap must block cutoff advancement instead of fabricating completeness.

**Handoff:** manifests, image lock, capacity report, volume map, archive format
fixtures and recovery report. **Rollback:** keep original data/checkpoints and the
last committed manifest; storage deletion is never the default rollback.

## P4 — Distributed speed layer and hourly products

**Depends on:** P2/P3. **Reuse:** executor-partition writes and guarded revision logic.

**Status (2026-12-17):** code, manifests, and tests for P4.1–P4.5 (`streaming/speed.py`,
`streaming/speed_core.py`, `streaming/run_admin.py`, `database/speed.py`,
`deploy/k3s/spark-speed.yaml`, `deploy/k3s/jobs/speed-experiment/`) and P4.6
(`streaming/demos/`, `deploy/k3s/jobs/spark-demos/`) are implemented; see the
[P4 speed handoff](evidence/p4-speed-layer-handoff.md) and
[P4.6 Spark demos handoff](evidence/p4-6-spark-demos-handoff.md). The gate stays **open**
pending Spark test runs on Node A and real-cluster evidence.

Tasks:

- **P4.1:** Integrate shared preprocessing for live and isolated experiment jobs.
  Retain strict source-envelope checks and raw rejections. Resolve the exact topic
  dispatch inconsistency.
- **P4.2:** Persist immutable decisions/receipts and revision state. Update an
  affected-key input version/dirty marker whenever an input dependency changes.
- **P4.3:** Compute PM2.5 station/hour products from winning sensor revisions;
  produce weather variable products, coverage, counts and warnings. Use distributed
  transformations; never collect the full dataset into driver memory.
- **P4.4:** Recompute affected keys from complete current facts, then publish only
  if the dependency version has not changed. Persist explicit unusable/null
  products. Retry dirty keys after failures.
- **P4.5:** Add source freshness, processing lag, duplicate/rejection metrics and
  backpressure controls. Keep archive/speed checkpoints distinct.
- **P4.6:** Add Spark SQL coursework evidence on real outputs: windows, pivots,
  joins and partitioning. Separate diagnostic output-mode demonstrations from
  authoritative correction-aware state.

**Acceptance:** local and Spark semantic outputs match; repeated delivery and
restart do not change logical counts; null corrections retract means; missing
weather variables do not invalidate unrelated valid ones; coverage stays within
[0,1] or is unknown; newer inputs cannot be overwritten by stale recomputation.

**Tests:** partition/order permutations, partial Mongo failure, duplicate offsets,
late correction, concurrent recompute, source stale/processor fresh and the reverse.

**Handoff:** speed parity report, retry evidence, measured latency and product schema.
**Boundary:** speed products remain provisional until P5 consistency is proved.

## P5 — Batch rebuild and reconciled serving

**Depends on:** P4 and committed archive support.

**Status (2026-12-07):** P5.1–P5.6 implemented and tested on synthetic archives, ahead of
P4; see the [handoff](evidence/p5-batch-serving-handoff.md). Acceptance stays open: it
needs real archive data on the cluster, and P4 for speed/batch agreement.

Tasks:

- **P5.1:** Implement `streaming/quality_batch.py` using shared rules and a frozen
  cutoff vector; add a live batch entry point without duplicating semantics.
- **P5.2:** Rebuild current facts, hourly products and quality summaries from all
  relevant records at/below the cutoff, resolving revisions before filtering.
- **P5.3:** Write immutable generation rows, manifest, checksums/counts and
  validation status; atomically compare-and-swap the active generation pointer.
- **P5.4:** Implement proposed `database/serving.py` per-key resolution, dirty-key
  invalidations and read fencing, including weather/catalog dependencies.
- **P5.5:** Support rule-version rebuilds and isolated quarantine reprocessing.
  Compare versions side by side before promotion.
- **P5.6:** Test interrupted publication, concurrent generations, post-cutoff
  corrections, absent batch rows and retries.

**Acceptance:** speed/batch agree at equivalent input coverage; no double counting;
a new null correction never reveals an old non-null batch value; failed builds
leave the previous active generation intact; API-facing reads report stale/
recomputing status when no complete eligible product exists.

**Handoff:** generation manifest example, resolver test matrix, failure-injection
report and rule migration procedure. **Rollback:** atomically select a validated
compatible prior generation only if per-key freshness guards still apply.

## P6 — API and comparison dashboard

**Depends on:** P5 for integrated acceptance; contract/mock work may start earlier.

**Status 2026-12-07:** P6.1–P6.4 implemented and tested on synthetic data; P6.5 has
API contract and dashboard component tests plus a manual demo-mode browser check.
The gate stays open until the workflows run on P5 output. See the
[handoff](evidence/p6-api-dashboard-handoff.md).

The [Forecast tab](api-dashboard.md#forecast-view) now renders the P7 predictions
and model metrics, including missing or unavailable horizons. The optional
[Grafana monitoring dashboard](deployment.md#monitoring-setup-what-exists) tracks
serving replica readiness and points the speed lag exporter at the live
checkpoint. See the [forecast and monitoring handoff](evidence/p6-forecast-monitoring-handoff.md)
for local tests and the checks still needed on the cluster.

Tasks:

- **P6.1:** Package a FastAPI service with validated scope/run/window parameters,
  bounded pagination, health/readiness, sanitized errors and serving resolver use.
- **P6.2:** Implement station/history/quality/comparison/forecast contract routes
  from [API/dashboard](api-dashboard.md). Pending forecast availability is explicit.
- **P6.3:** Build React monitoring, paired comparison, quality drill-down and
  forecast views. Show missingness, freshness, provisional status and rule versions.
  The [station map](api-dashboard.md#monitoring-view) uses scoped catalog
  coordinates and shares station selection with the rest of Monitoring.
- **P6.4:** Protect evaluator-only labels and live/experiment boundaries; provide
  aggregate evaluation reports through a distinct authorized report interface.
- **P6.5:** Add API tests and browser workflows against seeded integration data.

**Acceptance:** a teammate can distinguish normal/noisy/raw/processed outputs,
inspect a repair/quarantine example, observe a null correction and batch takeover,
and see honest empty/error/stale states. No fake forecasts or connected gap lines.

**Handoff:** API schema, UI screenshots from actual seeded flows, accessibility/
error-state checks and startup guide.

## P7 — Forecasting and noise robustness

**Depends on:** P1 feasibility, P2 quality, P5 stable features.

**Status (2026-12-17):** code, manifests, API wiring, and tests for P7.1–P7.6 (`ml/`,
`database/forecasts.py`, `api/`, `deploy/k3s/jobs/ml/`) are implemented; see the
[P7 handoff](evidence/p7-forecasting-handoff.md). The gate stays **open** pending Spark
test runs on Node A and evaluation on genuine multi-week P1 history.

Tasks:

- **P7.1:** Implement `ml/quality_features.py` and feature snapshots with event time,
  availability, missingness and data-quality indicators.
- **P7.2:** Freeze chronological splits, at least 24-hour label separation for
  24-hour targets, station eligibility and train-only imputation/scaling.
- **P7.3:** Train persistence and one pooled MLlib GBTRegressor with horizon as an
  input feature. Persist feature/model versions and artifacts; retain the labeled
  baseline for serving when validation does not support learned-model promotion.
- **P7.4:** Evaluate normal features, noisy untreated features where representable,
  and noisy preprocessed features against the same untouched reference targets.
- **P7.5:** Publish 1–24-hour predictions with input cutoff, forecast origin,
  model/rule versions and quality status; add dashboard metrics and comparison.
- **P7.6:** Run availability/leakage tests and document coverage/sample exclusions.

**Acceptance:** reproducible per-horizon MAE/RMSE/sample counts, persistence
comparison, fixed reference labels, training-only preprocessing and no future
weather leakage. Beating persistence is a result to measure, not a guaranteed gate.

If history cannot support valid splits, acquire more data or report the blocker;
do not claim P7 complete using fabricated history.

**Handoff:** model card, split manifest, feature lineage, metrics and inference example.

## P8 — Integrated assessment release

**Depends on:** P6/P7 and all preceding core gates.

**Status (2026-12-17):** P8.2 benchmark tooling (`bench/generate.py`, `bench/run.py`,
`bench/report.py`, `deploy/k3s/jobs/bench/`) and P8.6 monitoring tooling
(`deploy/k3s/scripts/{check-health,collect-evidence}.sh`, Spark History Server, optional
`deploy/k3s/monitoring/`) are written and ready for cluster execution; see the
[P8.2/P9 handoff](evidence/p8-2-p9-bench-graph-handoff.md) and
[P3.2 infra handoff](evidence/p3-2-infra-handoff.md). P8.1–P8.7 acceptance remains **open**
until the cluster runs and course report are completed.

Tasks:

- **P8.1:** Execute the end-to-end use cases on Kubernetes with both data domains.
- **P8.2:** Benchmark documented sizes/rates and save Spark plans, stages, resource
  metrics and bottleneck analysis.
- **P8.3:** Demonstrate collector/outbox, Spark, archive and batch-publication
  recovery; verify planned stop/deallocate/restart.
- **P8.4:** Record Azure costs, retained disk/IP charges, operating hours and
  remaining credit. Export essential artifacts off the cluster.
- **P8.5:** Finalize runbook commands, environment lock, evidence index and demo
  presentation against actual implementation.
- **P8.6:** Set up and document monitoring that fits the cluster budget; see
  [course requirements](course-requirements.md#report-requirements).
- **P8.7:** Write the course report: big-data suitability, architecture,
  implementation and Lessons Learned in the course template. Check every row of
  [course requirements](course-requirements.md) has evidence or a stated gap.

**Acceptance:** another teammate reproduces the demo from the runbook; every core
claim points to evidence; no unresolved data-loss, leakage or stale-value revival
bug remains. Course details the guidelines don't give (grading, deadline, format)
are explicitly marked for instructor confirmation.

**Handoff:** release commit, reproducibility manifest, evidence index, limitations
and shutdown/retention decision.

## P9 — Optional graph extension

**Status (2026-12-17):** station graph implementation (`bench/graph.py`,
`deploy/k3s/jobs/graph/`, `tests/test_bench_graph.py`) is written and ready for cluster
execution; see the [P8.2/P9 handoff](evidence/p8-2-p9-bench-graph-handoff.md).

Only after core gates pass and budget/time remain. The course guidelines list
GraphFrames among the Spark skills, so aim for at least a small version; see
[course requirements](course-requirements.md#spark-skills). Build station relationships
using distance and/or training-window correlations; document edge thresholds and
missing-data handling. Run GraphFrames algorithms, publish a small interpretable
output and measure cost. Do not infer causality from correlation, and do not
install graph infrastructure merely to list another technology.

## Universal definition of done

Every task provides code/config changes, meaningful tests, exact commands,
observed results, updated owner documentation, known limitations and a bounded
next task. A failed/skipped dependency is not a pass. Use the
[agent handoff template](agent-workflow.md) and
[evaluation matrix](evaluation.md).
