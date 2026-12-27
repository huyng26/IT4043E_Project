# Documentation guide

All documents are in English so teammates and coding agents can share a single
implementation contract.

## Reading paths

- New teammate: current state → architecture → use cases → course requirements.
- Coding agent: [contributing guide](../CONTRIBUTE.md) → current state → assigned
  phase → relevant contracts → agent workflow → affected source and tests.
- Demo operator: deployment and operations → evaluation.
- Quality/ML contributor: data contracts → data quality → batch serving → forecasting.
- Report writer: course requirements → architecture → evaluation → evidence.

## Document ownership

Start and plan:

| Document | Authoritative subject |
| --- | --- |
| [Current state](current-state.md) | What exists today and its limitations |
| [Scope review](scope-review.md) | What to simplify, what to preserve and which course evidence to collect first |
| [Course requirements](course-requirements.md) | Course guidelines, coverage status, report and Lessons Learned plan |
| [Report draft](report-draft.md) | Draft big-data 4V suitability analysis and 11-category Lessons Learned (`[Pending cluster run]` markers until P1/P3.2–P9 finish) |
| [Architecture and system design](architecture.md) | Scope, decisions, invariants, components, data flow and isolation |
| [Use cases](use-cases.md) | User workflows, failure behavior and demo order |
| [Phase plan](implementation-plan.md) | P0–P9 tasks, dependencies and acceptance |
| [Agent workflow](agent-workflow.md) | Task boundaries, review and handoff |

Contracts and components, in pipeline order:

| Document | Authoritative subject |
| --- | --- |
| [Collectors](collectors.md) | Collection, snapshots, source feasibility and historical source evidence |
| [Data contracts](data-contracts.md) | Versions, identities, envelopes, snapshots and MongoDB storage |
| [Data quality](data-quality.md) | Fault and preprocessing policy, code map, experiment runbook and history |
| [Streaming](streaming.md) | Speed and archive processing |
| [Batch/serving](batch-serving.md) | Archive cutoffs, generations and reconciliation |
| [API/dashboard](api-dashboard.md) | Product contracts and display behavior |
| [Forecasting](forecasting.md) | Features, evaluation and inference |

Run and prove:

| Document | Authoritative subject |
| --- | --- |
| [Deployment and operations](deployment.md) | Kubernetes topology, budget, install/start/stop, recovery, monitoring, and [local one-node rehearsal](../deploy/local/README.md) |
| [Evaluation](evaluation.md) | Test levels, metrics, performance protocol, station graph (P9) and evidence rules |
| [Evidence](evidence/) | Phase handoffs: P0 baseline, P1 snapshot, P2 paired quality, [P3 K3s/archive](evidence/p3-k3s-archive-handoff.md), [P3.2 infra](evidence/p3-2-infra-handoff.md), [P4 speed](evidence/p4-speed-layer-handoff.md), [P4.6 Spark demos](evidence/p4-6-spark-demos-handoff.md), [P5 batch/serving](evidence/p5-batch-serving-handoff.md), [P6 API/dashboard](evidence/p6-api-dashboard-handoff.md), [P7 forecasting](evidence/p7-forecasting-handoff.md), [P8.2/P9 bench & graph](evidence/p8-2-p9-bench-graph-handoff.md) |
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
