# Documentation guide

All documents are in English so teammates and coding agents can share a single
implementation contract.

## Reading paths

- New teammate: current state → system design → architecture → use cases.
- Coding agent: [contributing guide](../CONTRIBUTE.md) → current state → assigned
  phase → relevant contracts → agent workflow → affected source and tests.
- Demo operator: deployment → operations → evaluation.
- Quality/ML contributor: data contracts → data quality → batch serving → forecasting.

## Document ownership

| Document | Authoritative subject |
| --- | --- |
| [Current state](current-state.md) | Existing implementation and limitations |
| [System design](system-design.md) | Scope, decisions and invariants |
| [Architecture](architecture.md) | Components, flows and isolation |
| [Use cases](use-cases.md) | User workflows and failure behavior |
| [Phase plan](implementation-plan.md) | P0–P9 tasks, dependencies and acceptance |
| [Agent workflow](agent-workflow.md) | Task boundaries, review and handoff |
| [Data contracts](data-contracts.md) | Versions, identities, envelopes and snapshots |
| [Collectors](collectors.md) | Collection behavior and bounded-profile extension |
| [Data quality](data-quality.md) | Faults, preprocessing and coverage policy |
| [Quality implementation](data-quality-implementation.md) | File-level reuse and changes |
| [Quality handoff](quality-handoff.md) | Current runnable experiment and historical evidence |
| [Streaming](streaming.md) | Speed and archive processing |
| [Batch/serving](batch-serving.md) | Archive cutoffs, generations and reconciliation |
| [MongoDB schema](mongodb-schema.md) | Current and proposed storage |
| [API/dashboard](api-dashboard.md) | Product contracts and display behavior |
| [Forecasting](forecasting.md) | Features, evaluation and inference |
| [Deployment](deployment.md) | Kubernetes topology, resources and budget |
| [Operations](operations.md) | Startup, shutdown and recovery |
| [Evaluation](evaluation.md) | Tests, metrics and coursework evidence |
| [Source feasibility](source-feasibility.md) | Historical observations and new data gates |
| [Snapshot handoff](evidence/p1-snapshot-handoff.md) | P1.3/P1.4 local tooling, tests, hashes and remaining gates |
| [Paired quality handoff](evidence/p2-paired-quality-handoff.md) | P2 local paired run, fault matrix, tests and remaining gates |
| [K3s and archive handoff](evidence/p3-k3s-archive-handoff.md) | P3 manifests and raw archive, tests and remaining gates |
| [Diagrams](diagrams/README.md) | Canonical diagrams and worked examples |
| [Presentations](presentations/README.md) | Slide migration and demo storyboard |

## Status and maintenance

**Implemented** means supported by code; **target** means still to be built.
**Historical evidence** is a previously recorded result, not a new verification.
**Optional** means outside the core release.

P0–P8 are core; P9 is optional. Phases describe dependencies, not days. An existing
module does not complete a phase without its acceptance evidence.

Edit the owning contract before a shared interface. Link to it instead of copying
rules into multiple documents. Proposed paths and interfaces are labeled; never
present proposed CLIs as runnable commands. Update status and evidence when code
lands.

Mermaid diagrams are the canonical new design. Existing image, Excalidraw and
PowerPoint assets are historical until explicitly regenerated. Keep credentials,
large datasets, generated runs and model binaries out of Git.
