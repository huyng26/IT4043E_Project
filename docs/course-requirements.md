# Course requirements and coverage

This page maps the IT4043E milestone project guidelines to this project: what each
requirement asks for, what the project has today, and which phase closes the gap.
Use it to pick the next piece of work and to check the final report before
submission. Phases and their gates are in the [phase plan](implementation-plan.md).

**Source:** "Guidelines for Milestone Project" on the
[IT4043E course page](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing)
(page last updated 2026-09-05, read 2026-12-14). Re-read the page before the final
report in case it changes.

The page does **not** give grading weights, a submission deadline, team size,
presentation format or a list of deliverables. The teaching schedule puts capstone
presentations in weeks 13–15. Ask the instructor about anything we need beyond that.

**Status legend:** **Done**: code exists and is tested (it may still lack real-data or
cluster evidence). **Partial**: some of it exists. **Planned**: in a phase, no code
yet. **Gap**: not in the plan yet; this page proposes where it goes.

Last reviewed against `main` at `7cf352c` (P3, P5 and P6 merged).

## Summary

| Area | Status | Main remaining work |
| --- | --- | --- |
| Lambda architecture, end to end | Partial | P4: live speed products; P8: one run from source to dashboard |
| Technology stack | Partial | P3.2: run the stack on Kubernetes with real HDFS |
| Spark skills (18 items) | 7 done, 6 partial, 5 planned or gap | P4.6 streaming demos, P7 MLlib and joins, P8.2 performance evidence |
| Report: problem, architecture, implementation | Partial | Big-data suitability analysis; monitoring setup |
| Report: Lessons Learned | Gap | Write lessons as we go, using the template below |

The biggest risk is deployment: until P3.2 runs, everything has only run on Docker
Compose or locally, and the guidelines say "Docker alone is not encouraged".

## General requirements

| Requirement | Our answer | Status | Evidence or remaining work |
| --- | --- | --- | --- |
| A complete system that solves a real-world problem | Urban PM2.5 monitoring, data-quality comparison and 1–24 h forecasting | Done (design) | [Architecture](architecture.md#scope-and-sample) |
| Lambda **or** Kappa architecture | Lambda: speed layer, batch layer from immutable archive, per-key serving resolver | Partial | Batch (`streaming/quality_batch.py`) and resolver (`database/serving.py`) exist; live speed products are P4 |
| End-to-end pipeline: ingestion, processing, storage, visualization | Collectors → Kafka → Spark → HDFS/MongoDB → FastAPI → React | Partial | Each stage exists; they have never all run together on real data. P4 then P8.1 |

## Technical requirements

| Component | Required | Our choice | Status | Evidence or remaining work |
| --- | --- | --- | --- | --- |
| Data processing | Apache Spark | PySpark 3.5.8 | Done | `streaming/spark.py`, `streaming/archive.py`, `streaming/spark_products.py`, `streaming/quality_batch.py` |
| Distributed storage | HDFS or equivalent | HDFS raw archive, replication 2 | Partial | Archiver and batch read `hdfs://` roots; never run on a real HDFS cluster (P3.2) |
| Message queue | Kafka, RabbitMQ, … | Kafka 3.9.1 | Done | Compose today; K3s manifest in `deploy/k3s/kafka.yaml` |
| Database | NoSQL | MongoDB 8.0 | Done | [MongoDB storage](data-contracts.md#mongodb-storage) |
| Deployment | Kubernetes or cloud; "Docker alone is not encouraged" | K3s on two Azure VMs | Partial | Manifests in `deploy/k3s` pass offline checks only. P3.2 (local K3s first, then Azure) |

## Spark skills

The guidelines require "intermediate-level Spark skills" across six groups. Each row
needs evidence in the report: the code, the query plan or output, and a short
explanation. "Done" below means the code exists; most rows still need a run on real
data or the cluster to produce report evidence.

| Group | Item | Where we show it | Status | Phase |
| --- | --- | --- | --- | --- |
| Complex aggregations | Window functions, advanced aggregation | Revision and delivery selection with `Window.partitionBy` and conditional aggregation in `streaming/spark_products.py`; rolling lags/means for forecast features | Done; rolling features planned | P5, P7.1 |
| | Pivot and unpivot | Weather unpivot to one row per variable and pivot back (`spark_products.py`) | Done | P5 |
| | Custom aggregation functions | Coverage-weighted station/day statistic as a Pandas aggregate UDF | Gap | P4.6 |
| Advanced transformations | Multiple stages of transformations | Parse → repair → revisions → quality → products (`spark_products.py`) | Done | P5 |
| | Chaining complex operations | Same pipeline, plus explode/higher-order aggregation | Done | P5 |
| | Custom UDFs for business logic | Rules run in `mapPartitions`, not as a UDF. Add a quality-classification UDF and compare it with a native expression | Partial | P4.6 |
| Join operations | Broadcast joins | Small cutoff-range table broadcast in `spark_products.read_archive`; add catalog/station-mapping dimension | Done (small); extend | P5, P7.1 |
| | Sort-merge joins | PM2.5 history × weather history for features, shown in the executed plan | Planned | P7.1 |
| | Multiple-join optimization | PM2.5 + weather + catalog feature join: filter early, align keys, broadcast dimensions; before/after plans | Planned | P7.1 |
| Performance optimization | Partition pruning and bucketing | Batch writes `partitionBy("date")`; still need a date-filtered read showing `PartitionFilters`. Bucketing: benchmark tables bucketed by station | Partial | P8.2 |
| | Caching and persistence | `persist(MEMORY_AND_DISK)` and explicit `unpersist` in `quality_batch.py` and the streaming jobs; need cold/warm timings | Done; timings planned | P8.2 |
| | Query optimization and execution plans | `quality_batch --explain-path` saves formatted plans; collect them on real data | Done; evidence planned | P8.2 |
| Streaming processing | Structured Streaming, various output modes | Live job uses `foreachBatch`. Add small diagnostic queries in append, update and complete mode | Partial | P4.6 |
| | Watermarking and late data | Late corrections handled by revision selection, not `withWatermark`. Add a diagnostic 24 h watermark and report dropped-late counts | Gap | P4.6 |
| | State management; exactly-once | Checkpoints, idempotent Mongo writes and fenced archive commits give exactly-once *results*; no stateful operator yet. Add a stateful aggregation and a crash/replay test | Partial | P4.6, P8.3 |
| Advanced analytics | Machine learning (MLlib) | GBTRegressor vs persistence, horizons 1–24 h | Planned | P7 |
| | Graph processing (GraphFrames) | Station graph from distance and correlation; connected components or PageRank | Planned (optional) | P9 — see below |
| | Statistics, time series | Flatline/spike warnings exist in Python (`streaming/quality/warnings.py`); add Spark correlations, percentiles and rolling statistics | Partial | P7.1 |

Rules for the evidence, kept from the earlier coursework plan:

- Don't claim an optimization because a hint or config was set; adaptive execution
  can choose another strategy. Compare the executed plans and results.
- Keep diagnostic streaming state separate from the correction-aware serving facts.
  A late event beyond the diagnostic watermark must still reach the archive and the
  correction path. Use complete mode only on a small, bounded key space.
- Bucketing may need a catalog/metastore inside a bounded benchmark job; don't add a
  permanent service just for it.
- Tie every plan or timing to a commit, config and workload. See
  [evaluation](evaluation.md#performance-protocol).

**GraphFrames.** The plan keeps graph work optional (P9) so it can't block the core.
Because the guidelines list it, aim for a small version: build a station graph,
run one algorithm, and explain what it does and doesn't show. Correlation is not
pollution transport.

## Report requirements

| Section | Required content | Where it comes from | Status |
| --- | --- | --- | --- |
| 1. Problem definition | Selected problem | [Architecture](architecture.md) | Done |
| | Suitability for big data | Not written. Argue with volume (global OpenAQ catalog, 548k re-derived envelopes), velocity (continuous polling), variety (PM2.5 + weather vintages) and veracity (noisy data experiment) | Gap |
| | Scope and limitations | [Architecture: scope and exclusions](architecture.md#exclusions) | Done |
| 2. Architecture and design | Overall Lambda architecture | [Architecture](architecture.md#data-flow) | Done |
| | Components and roles | [Architecture: ownership](architecture.md#ownership) | Done |
| | Data-flow and interaction diagrams | [Diagrams](diagrams/README.md) | Done; regenerate images once the design is final |
| 3. Implementation details | Source code with documentation | Repository and these docs | Partial; grows with each phase |
| | Environment-specific configuration | `config/`, `.env.example`, `deploy/k3s/config/`, `deploy/k3s/secrets/*.env.example` | Done |
| | Deployment strategy | [Deployment and operations](deployment.md) | Partial; never run (P3.2) |
| | Monitoring setup | Only a list of what to watch ([monitoring minimum](deployment.md#monitoring-minimum)); no tool chosen | Gap — see below |
| 4. Lessons learned | Lessons in the template below, across the 11 categories | Nothing written | Gap |

**Monitoring.** Choose something that fits the two-node budget, for example: K3s
metrics-server (`kubectl top`), Spark UI and event logs, Kafka consumer lag from
`kafka-consumer-groups.sh`, API `/health`, and a small script that saves these
during each session. Add Prometheus and Grafana only if memory allows; measure it in
P3.7. Do this in P8 and save screenshots and numbers as evidence.

## Lessons Learned

The guidelines expect each lesson in this structure:

```markdown
### Lesson X: [Lesson Title]

**Problem Description**
- Context and background
- Challenges encountered
- Impact on the system

**Approaches Tried**
1. Approach 1 — trade-offs
2. Approach 2 — trade-offs

**Final Solution**
- Detailed solution and implementation
- Metrics and results

**Key Takeaways**
- Technical insights
- Best practices
- Recommendations
```

The page lists 11 categories. Write lessons when the problem happens, while the
numbers are fresh, and keep them in the report draft. Candidate lessons we already
have material for:

| # | Category | Sub-topics on the course page | Candidate lesson from this project |
| --- | --- | --- | --- |
| 1 | Data Ingestion | Diverse sources, data quality, late data, duplicates and versioning | OpenAQ `hasFlags: false` read as flagged; fix and re-derivation of 548,177 envelopes. Revision selection before usability filtering |
| 2 | Data Processing with Spark | Job optimization, memory, partition tuning, cost-based optimization | Executor-partition Mongo writes instead of collecting to the driver; persist and unpersist in batch |
| 3 | Stream Processing | Exactly-once, windowing, state, recovery | At-least-once delivery made safe by idempotent writes; restart from 745 to 2,996 decisions without duplicates |
| 4 | Data Storage | Formats, partitioning, compression, hot/cold data | Raw bytes in Parquet binary columns; archive partitions by ingestion date, products by event date; HDFS vs MongoDB roles |
| 5 | System Integration | Service discovery, error handling, circuit breaker, load balancing | Collector outbox with ACK before marking published; 429 deferral and backoff; K8s service DNS |
| 6 | Performance Optimization | Caching, query optimization, resource allocation, bottlenecks | Measured p95 16.7 s replay latency (2 s trigger); P8.2 benchmarks |
| 7 | Monitoring & Debugging | Metrics, alerts, log aggregation, root cause | Needs the monitoring setup above; the flag bug above is a root-cause story |
| 8 | Scaling | Horizontal vs vertical, auto-scaling, resource planning, cost | Two-node capacity plan inside USD 80; one heavy Spark job at a time |
| 9 | Data Quality & Testing | Validation, unit/integration/performance tests | Paired normal/noisy experiment; unit fakes vs real-service integration tests |
| 10 | Security & Governance | Access control, encryption, audit logging, compliance | Secrets kept out of Git; evaluator labels kept away from processors; live/experiment database guard; no Mongo auth in Compose |
| 11 | Fault Tolerance | Recovery, replication, backup, disaster recovery | Fenced archive commits; HDFS replication 2 is not a NameNode backup; stop-session backups |

## Plan to cover the gaps

In order of how much coverage each step buys:

1. **P3.2 — run on Kubernetes.** Local K3s first, then Azure within the budget. This
   covers the Kubernetes, HDFS and distributed-Spark requirements at once.
2. **P4 with P4.6 — speed layer and streaming skills.** Output modes, a diagnostic
   watermark, a stateful aggregation, a business UDF and the custom aggregate.
3. **P7 — MLlib, joins and time series.** Sort-merge and multi-join feature
   pipeline, rolling statistics, GBTRegressor vs persistence.
4. **P8.2 — performance evidence.** Partition pruning, bucketing, cache timings and
   saved plans on the 100,000 and 1 million record workloads.
5. **P8 — monitoring setup** and the end-to-end demo.
6. **P9 (small) — GraphFrames.**
7. **Report** — big-data suitability, then Lessons Learned, written throughout.

When a phase lands, update the status columns on this page in the same pull request.
