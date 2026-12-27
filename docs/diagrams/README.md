# Architecture diagrams

The canonical target architecture is the Mermaid view in
[architecture](../architecture.md). The editable Mermaid files here mirror its
system view and add data/deployment views. Renderers supporting Mermaid can show
the fenced diagrams directly; no image-generation tool is required.

| Current target view | Editable source | Owning contract |
| --- | --- | --- |
| System and experiment flow | [system-architecture.mmd](system-architecture.mmd) | [Architecture](../architecture.md) |
| Data lifecycle | [data-architecture.mmd](data-architecture.mmd) | [Data contracts](../data-contracts.md), [batch/serving](../batch-serving.md) |
| Two-node Kubernetes deployment | [deployment-architecture.mmd](deployment-architecture.mmd) | [Deployment](../deployment.md) |

Read [worked examples](worked-examples.md) for concrete records and
[design rationale](design-rationale.md) for tradeoffs. Diagrams describe the target,
not which services currently exist or are healthy.

## Start here: the system in plain words

No background needed. Each picture explains one idea.

| Picture | Assets |
| --- | --- |
| The big picture | [Excalidraw](simple-1-big-picture.excalidraw), [PNG](simple-1-big-picture.png) |
| Which number do you see? | [Excalidraw](simple-2-which-number.excalidraw), [PNG](simple-2-which-number.png) |
| The fast lane | [Excalidraw](simple-3-fast-lane.excalidraw), [PNG](simple-3-fast-lane.png) |
| The safe copy | [Excalidraw](simple-4-safe-copy.excalidraw), [PNG](simple-4-safe-copy.png) |
| Testing with bad data | [Excalidraw](simple-5-testing-with-bad-data.excalidraw), [PNG](simple-5-testing-with-bad-data.png) |
| Monitoring with Grafana | [Excalidraw](simple-6-monitoring.excalidraw), [PNG](simple-6-monitoring.png) |

## Current system, technical detail (checked 2026-12-21)

These drawings show what the code and the cluster do now, unlike the target
views below. Open the `.excalidraw` files at <https://excalidraw.com> to edit them.

| Current view | Assets |
| --- | --- |
| System overview | [Excalidraw](current-1-system-overview.excalidraw), [PNG](current-1-system-overview.png) |
| Quality experiments | [Excalidraw](current-2-quality-experiments.excalidraw), [PNG](current-2-quality-experiments.png) |
| Deployment today | [Excalidraw](current-3-deployment.excalidraw), [PNG](current-3-deployment.png) |
| Speed pipeline | [Excalidraw](streaming-1-speed-pipeline.excalidraw), [PNG](streaming-1-speed-pipeline.png) |
| Archive pipeline | [Excalidraw](streaming-2-archive-pipeline.excalidraw), [PNG](streaming-2-archive-pipeline.png) |
| Correction example | [Excalidraw](streaming-3-correction-example.excalidraw), [PNG](streaming-3-correction-example.png) |
| All streaming queries | [Excalidraw](streaming-4-query-list.excalidraw), [PNG](streaming-4-query-list.png) |

## Data lifecycle

```mermaid
flowchart LR
  Capture[Captured source responses] --> Outbox[Durable collector outbox]
  Outbox --> Kafka[Live or experiment Kafka]
  Kafka --> Raw[Immutable raw archive]
  Raw --> Cutoff[Committed cutoff and frozen context]
  Kafka --> Decisions[Versioned decisions and receipts]
  Decisions --> Revisions[Observation revisions and weather vintages]
  Revisions --> Current[Current facts and dependency journal]
  Current --> Speed[Complete speed products with invalidations]
  Cutoff --> Batch[Immutable batch generation]
  Batch --> Pointer[Validated active-generation pointer]
  Speed --> Resolve[Version-fenced per-key reads]
  Pointer --> Resolve
  Batch --> Features[Availability-aware features]
  Features --> Model[Versioned model and predictions]
```

## Kubernetes placement

```mermaid
flowchart TB
  Operator[Restricted operator access] --> A
  subgraph A[Node A: K3s server - 4 vCPU / 16 GiB]
    CP[Control plane]
    K[Kafka]
    NN[HDFS NameNode]
    D1[DataNode A]
    E1[Spark executor A]
  end
  subgraph B[Node B: K3s agent - 4 vCPU / 16 GiB]
    M[MongoDB]
    D2[DataNode B]
    E2[Spark executor B]
  end
  NN --> D1
  NN --> D2
  K --> E1
  K --> E2
  E1 --> M
  E2 --> M
  Apps[Collector / Spark driver / archiver / API / UI] --> A
  Apps --> B
  Jobs[On-demand batch and ML share executor capacity] --> A
  Jobs --> B
```

Placement of lightweight applications is decided by the tested resource envelope.
The diagram does not mean every heavy application runs concurrently. Persistent
volumes are node-bound; two DataNodes and replication 2 do not make all services HA.

## Historical assets

The existing files below predate the new design and are retained as historical
working material. Do not use them as the current design in a report.

| Historical view | Assets |
| --- | --- |
| System | [Excalidraw](system-architecture.excalidraw), [SVG](system-architecture.svg), [PNG](system-architecture.png) |
| Data | [Excalidraw](data-architecture.excalidraw), [SVG](data-architecture.svg), [PNG](data-architecture.png) |
| Deployment | [Excalidraw](deployment-architecture.excalidraw), [SVG](deployment-architecture.svg), [PNG](deployment-architecture.png) |
| Combined | [Excalidraw](overall-architecture.excalidraw) |

In particular, older drawings may show kind, three DataNodes, mandatory graph work
or an incomplete noise branch. The current design uses two-node K3s, replication 2,
paired both-domain experiments and optional graph work.

## Maintenance

Edit the owner document first, then update its corresponding .mmd source. Keep
names, scope boundaries, replication counts and implementation labels consistent.
Export fresh report images only from the revised sources, and label them with
design/commit version. Do not overwrite historical binaries without reviewing the
rendered result.
