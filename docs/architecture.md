# Architecture

**Status: target Lambda Architecture.** Current executable paths are listed in
[current state](current-state.md).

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
