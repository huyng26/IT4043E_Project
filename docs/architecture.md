# Architecture and system design

**Status: target design.** What actually runs today is in
[current state](current-state.md); how the design maps to the course rubric is in
[course requirements](course-requirements.md).

The application demonstrates distributed data engineering: collect PM2.5/weather,
introduce controlled defects, measure preprocessing, serve current and corrected
history, and forecast PM2.5.

## Decisions

| Area | Choice | Reason |
| --- | --- | --- |
| Architecture | Lambda: speed, batch, reconciled serving | Provisional results plus reproducible correction |
| Required platform | Kubernetes; candidate K3s on two Azure VMs | Coursework requirement within budget |
| Core stack | Kafka, HDFS, Spark Streaming/SQL/MLlib, MongoDB, FastAPI, React | Distinct transport, storage, compute and product responsibilities |
| Experiment | Normal/noisy pair from one immutable multisource snapshot | Comparable inputs without modifying original data |
| Noise scope | Both PM2.5 and weather | Test the full downstream feature pipeline |
| Forecasting | PM2.5 horizons 1–24 h, persistence baseline | Core product outcome with measurable quality |
| GraphFrames | Optional P9 | Does not block the core |
| Cloud | USD 80 ceiling; 14 days at 6–8 h/day | Preserve at least USD 20 of credit |
| Availability | Demonstration system, not HA | Single broker, MongoDB instance and NameNode |

The operating window is not a development deadline. Resource provisioning needs
separate authorization; this design is not a deployment request.

## Scope and sample

P0–P8 complete the core: collection, snapshot, both-domain noise, shared
preprocessing, raw archive, speed/batch products, consistent serving, comparison
dashboard, forecasting and Kubernetes assessment evidence.

Start with approximately 20–50 stationary PM2.5 stations and their weather
mappings. Target 30 days of actual observations initially; extend toward 90 days
only if source availability and budget allow. This is a sizing hypothesis, not
proof of coverage or adequate forecast training data.

Retain global collection capability and add a bounded profile. Preserve other
pollutants in raw data without presenting them as processed PM2.5.

## Invariants

1. Preserve original bytes and provenance; corrupt separate copies before the
   speed/archive split.
2. Normal mode is a control, not guaranteed clean truth; run the same rules on it.
3. Processing cannot read fault labels, original answers or evaluator manifests.
4. Carry dataset/run/mode/rule/model identities through outputs and evaluation.
5. Choose the winning revision before usability filtering.
6. Separate duplicates, corrections, event time, availability and processing time.
7. Share deterministic preprocessing across local, speed and batch paths.
8. Keep missingness and flags explicit; never invent observed measurements or
   report unknown coverage as complete.
9. Batch cutoffs come from committed raw archives, not processing checkpoints.
10. Publish immutable batch generations through an atomic pointer; resolve per key
    and preserve invalidations.
11. Features obey availability; model evaluation is chronological with original
    reference targets.
12. Demonstrate recovery, quality and performance with reproducible evidence.

## Product expectations

Show station/hour PM2.5, coverage, quality warnings, source age and processing lag.
Compare normal, noisy raw and noisy processed results. Explain provisional/batch
status and stale/recomputing states. Provide forecast horizons and baseline metrics.

Keep gaps visible. No AQI labels are part of this release: they require a separate
standard and implementation.

## Workload targets

Benchmark 100,000 records first; 1 million is the next target and 5 million a
resource-dependent stretch. Expanded synthetic workloads never count as real
training history.

A provisional performance target is p95 publication-to-serving latency below two
minutes under a documented replay rate. Record startup, hardware, trigger interval
and queueing separately; P3/P4 measurements validate feasibility.

## Exclusions

No production HA claim, continuous global operation requirement, mandatory AKS,
additional-pollutant analytics, regulatory AQI interpretation, or graph dependency
for core completion.

Detailed contracts are in [data contracts](data-contracts.md),
[data quality](data-quality.md), and [batch/serving](batch-serving.md).
Implementation gates are in the [phase plan](implementation-plan.md).

## Data flow

```mermaid
flowchart TD
  AQ[OpenAQ PM2.5 and catalog] --> C[Collectors and durable outbox]
  W[Open-Meteo weather vintages] --> C
  C --> LK[Live Kafka topics]
  LK --> LA[Raw archiver]
  LA --> OR[Immutable original HDFS archive]
  LK --> LS[Live speed processor]
  OR --> F[Frozen multisource snapshot and catalog]
  F --> N[Normal replay]
  F --> I[Seeded noise injector]
  I --> X[Noisy replay]
  I -. evaluator-only labels .-> M[Private experiment manifest]
  N --> EK[Isolated experiment Kafka topics]
  X --> EK
  EK --> EA[Raw archiver]
  EA --> ER[Experiment HDFS archive]
  EK --> ES[Experiment speed processor]
  OR --> B[Batch rebuild at committed cutoff]
  ER --> B
  LS --> S[Speed facts and products]
  ES --> S
  B --> G[Immutable batch generations]
  S --> R[Per-key serving resolver]
  G --> R
  R --> API[FastAPI]
  API --> UI[React monitoring and comparison]
  G --> ML[MLlib features and forecasts]
  ML --> API
  M --> E[Evaluator]
  G --> E
  S --> E
```

Both experiment paths archive their actual delivered bytes after corruption.
Rebuilding noisy history from only the clean original archive would invalidate
the comparison.

## Independent dimensions

| Dimension | Values | Meaning |
| --- | --- | --- |
| Scope | Live / experiment | Ongoing source collection / frozen controlled run |
| Mode | Normal / noisy | Same snapshot without / with injected changes |
| Execution | Local / speed / batch | Reference / provisional / reproducible rebuild |

Normal experiments never share the live database. Noisy speed and batch use the
same deliveries, not independently regenerated faults.

## Ownership

| Component | Owns | Excludes |
| --- | --- | --- |
| Collectors | Fetches, provenance, jobs, outbox | Fault injection and serving aggregates |
| Snapshot builder | Frozen inputs, catalog, mapping and hashes | Future information unavailable to a run |
| Injector | Seeded mutations, schedule, private labels | Cleaning decisions |
| Archiver | Bytes, coordinates, verified coverage | Data validity decisions |
| Shared preprocessing | Repairs, validation, flags and lineage | Manifest answers |
| Speed layer | Decisions, revision state, affected-key products | Rewriting raw history |
| Batch layer | Fixed-cutoff rebuild and generation validation | Partially published generations |
| Serving resolver | Per-key consistent selection | Adding batch and speed averages |
| Forecasting | Versioned features, models and predictions | Rewriting observations or targets |
| Evaluator | Expected outcomes and evidence | Supplying labels to processors |

## Persistence and delivery

Collector MongoDB holds control state and the outbox. Kafka buffers transport.
HDFS preserves raw history, snapshot/generation manifests and model artifacts.
Serving MongoDB holds bounded query projections. Experiment storage is isolated,
and every experiment key includes run scope.

Each archive/speed query has its own checkpoint, including dataset and rule
version. Delivery is at least once; idempotent writes and guarded publication
produce stable logical results. A processed offset is not proof of archival.

## Deployment

Two K3s nodes host one Kafka broker, one MongoDB instance, one HDFS NameNode and
two DataNodes placed on different nodes with replication factor 2. Spark drivers
and executors are Kubernetes pods. The server/control-plane node also runs
workloads.

Persistent services have stable storage and identities. API/dashboard are
Deployments. Batch/training are scheduled on demand so the small cluster does not
run every heavy job simultaneously. See [deployment](deployment.md).

## Consistency

Batch uses a verified archive partition-offset vector. Keys changed beyond that
cutoff use a complete speed recomputation or return recomputing status. Invalid
latest values publish explicit invalidations so an old batch value cannot reappear.

Weather vintages, catalog versions and station mappings are also dependencies.
See the full protocol in [batch/serving](batch-serving.md).

Kafka provides decoupling; HDFS supplies replayable history; Spark demonstrates
stream/batch analytics; MongoDB supports product queries; Kubernetes provides
deployment and resource-management evidence. New technologies need a concrete
purpose and acceptance evidence.
