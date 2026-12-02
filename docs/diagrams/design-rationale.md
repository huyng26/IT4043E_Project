# Design rationale and tradeoffs

## Why Lambda

The project needs to demonstrate timely provisional results and reproducible
historical correction. Speed processing responds to new inputs; batch rebuilds
from immutable archived candidates; serving chooses a consistent result per key.

The main cost is duplicated execution paths and reconciliation complexity.
Shared rules, fixed input cutoffs and parity tests control that cost.
[Batch/serving](../batch-serving.md) defines the protocol.

## Why controlled normal/noisy pairs

Real API responses can look clean while still containing gaps, flags and unusable
periods. Controlled corruption creates known defects for evaluating preprocessing.
A normal control from the same frozen snapshot separates natural defects from
injected changes.

Both PM2.5 and weather are required because weather becomes a forecast feature.
Corruption must happen before speed/archive branching so batch sees the same
damaged candidates. Private evaluator labels cannot become repair hints.

## Why these technologies

| Technology | Demonstrated responsibility | Tradeoff |
| --- | --- | --- |
| Kafka | Buffering, independent consumers, replay coordinates | Single broker is not HA; retention is finite |
| HDFS | Distributed raw/derived storage and reproducible batch input | NameNode backup and small-cluster overhead |
| Spark Streaming/SQL | Distributed quality, joins, aggregation and batch rebuild | State/resource tuning and retry-safe sinks |
| MongoDB | Indexed facts, guarded revisions and product queries | Cross-collection consistency needs explicit protocol |
| MLlib | Reproducible distributed forecasting pipeline | Small genuine datasets may favor simple baselines |
| FastAPI/React | Explainable monitoring/comparison product | Product work follows stable contracts |
| K3s/Kubernetes | Scheduling, persistent services, resource limits and recovery | Two nodes require careful placement and operation |
| GraphFrames | Optional station relationship analysis | Adds dependency/resource cost; deferred until core passes |

Do not add a second streaming engine, object store, scheduler or database solely
to increase the technology count. A new component needs a task, owner, cost and
acceptance evidence.

## Why two Azure VMs

The user requires Kubernetes, has USD 100 credit, wants at most USD 80 spent, and
expects 6–8-hour sessions over two weeks. Two candidate D4as_v5 VMs allow actual
cross-node executor/DataNode evidence while remaining within the planning range.

The system is a demonstration cluster. K3s and HDFS replication do not supply
application HA. Scheduled deallocation requires durable disks and reliable restart;
it also means the application is not a 24/7 monitoring service.

## Why preserve revisions and explicit invalidations

Repeated collection is not a new observation. Corrections can change a value to
null or unusable. Filtering invalid values before choosing the latest revision
would wrongly restore an earlier value.

A missing speed row is ambiguous, so the target stores explicit invalidations and
dirty/recomputing state. Batch publication is immutable and atomic through a
pointer; per-key dependency checks prevent stale fallback.

## Why availability-aware forecasting

Weather valid time and fetch availability are different. Later-fetched weather or
later PM2.5 corrections can make a historical model look artificially accurate.
Chronological splits alone do not prevent that leakage; as-of feature selection
and fixed reference targets are also required.

Retrospective analysis is useful when honestly labeled. It cannot substitute for
causal/forward evidence. Persistence remains visible even if the learned model
does not improve on it.

## How to read the diagrams

Arrows show data or dependency flow. Storage boxes describe responsibility, not
automatic transaction boundaries. Dotted evaluator links indicate private labels,
not runtime inputs. All current Mermaid diagrams describe target behavior;
implementation status is maintained in [current state](../current-state.md).
