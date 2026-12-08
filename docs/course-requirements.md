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

Last reviewed against `main` at `ec3098c` (P3.2 infra, P4 speed, P4.6 demos, P7 forecasting, P8.2 benchmarks and P9 GraphFrames merged; Spark/K3s runs pending on Azure VMs).

## Summary

| Area | Status | Main remaining work |
| --- | --- | --- |
| Lambda architecture, end to end | Partial | Code complete; run end-to-end on real data on K3s (P8.1) |
| Technology stack | Partial | P3.2: execute Azure scripts, build images, run K3s with real HDFS and 2-node Spark executors |
| Spark skills (18 items) | 18 code written (all pending VM/cluster evidence) | Run Spark tests on Node A and execute all jobs on real/benchmark data to save plans and metrics |
| Report: problem, architecture, implementation | Partial | 4V suitability drafted in [report-draft.md](report-draft.md); collect real monitoring evidence |
| Report: Lessons Learned | Partial | All 11 categories drafted in [report-draft.md](report-draft.md#2-lessons-learned-11-categories--draft); replace `[Pending cluster run]` markers as cluster runs produce numbers |

The biggest risk is deployment: until P3.2 runs, everything has only run in CI or locally on Docker Compose, and the guidelines say "Docker alone is not encouraged".

## General requirements

| Requirement | Our answer | Status | Evidence or remaining work |
| --- | --- | --- | --- |
| A complete system that solves a real-world problem | Urban PM2.5 monitoring, data-quality comparison and 1–24 h forecasting | Done (design + code) | [Architecture](architecture.md#scope-and-sample) |
| Lambda **or** Kappa architecture | Lambda: speed layer (`streaming/speed.py`), batch layer (`streaming/quality_batch.py`) from immutable archive, per-key serving resolver (`database/serving.py`) | Partial | Code complete (`streaming/speed.py`, `streaming/speed_core.py`, `database/speed.py`, `deploy/k3s/spark-speed.yaml`, `deploy/k3s/jobs/speed-experiment/`); needs cluster execution and parity proof |
| End-to-end pipeline: ingestion, processing, storage, visualization | Collectors → Kafka → Spark → HDFS/MongoDB → FastAPI → React | Partial | All stages implemented; needs one real-data end-to-end run on K3s (P8.1) |

## Technical requirements

| Component | Required | Our choice | Status | Evidence or remaining work |
| --- | --- | --- | --- | --- |
| Data processing | Apache Spark | PySpark 3.5.8 | Done | `streaming/spark.py`, `streaming/speed.py`, `streaming/archive.py`, `streaming/spark_products.py`, `streaming/quality_batch.py`, `streaming/demos/`, `ml/`, `bench/` |
| Distributed storage | HDFS or equivalent | HDFS raw archive, replication 2 | Partial | Archiver, batch, speed checkpoints, ML, benchmarks and demos target `hdfs://` roots (`init-hdfs.sh`); never run on a real HDFS cluster (P3.2) |
| Message queue | Kafka, RabbitMQ, … | Kafka 3.9.1 | Done | Compose today; K3s manifest in `deploy/k3s/kafka.yaml` |
| Database | NoSQL | MongoDB 8.0 | Done | [MongoDB storage](data-contracts.md#mongodb-storage) |
| Deployment | Kubernetes or cloud; "Docker alone is not encouraged" | K3s on two Azure VMs | Partial | Azure scripts (`deploy/azure/`), VM bootstrap (`deploy/vm/`), K3s manifests, single-node rehearsal (`deploy/local/README.md`) and runbook written; needs the cluster run (P3.2) |

## Spark skills

The guidelines require "intermediate-level Spark skills" across six groups. Each row
needs evidence in the report: the code, the query plan or output, and a short
explanation. "Done (code)" below means the code and tests are written; every new
P4–P9 module still needs Spark test execution on Node A and a cluster run to produce
report evidence.

| Group | Item | Where we show it | Status | Phase |
| --- | --- | --- | --- | --- |
| Complex aggregations | Window functions, advanced aggregation | Revision/delivery selection (`streaming/spark_products.py`), rolling lags/means (`ml/quality_features.py`), and `percentile_approx`/`rollup`/`cube`/rolling window (`streaming/demos/advanced_agg.py`) | Done (code; cluster evidence pending) | P5, P4.6, P7.1 |
| | Pivot and unpivot | Weather unpivot to one row per variable and pivot back (`streaming/spark_products.py`) | Done (cluster evidence pending) | P5 |
| | Custom aggregation functions | Coverage-weighted station/day PM2.5 grouped-aggregate `pandas_udf` in `groupBy` and `Window` (`streaming/demos/custom_agg.py`) | Done (code; VM tests & evidence pending) | P4.6 |
| Advanced transformations | Multiple stages of transformations | Parse → repair → revisions → quality → products (`streaming/spark_products.py`) | Done (cluster evidence pending) | P5 |
| | Chaining complex operations | Same pipeline, plus explode/higher-order aggregation | Done (cluster evidence pending) | P5 |
| | Custom UDFs for business logic | Vectorized `pandas_udf` quality classification vs. native Spark expressions with parity & plan/timing comparison (`streaming/demos/udfs.py`) | Done (code; VM tests & evidence pending) | P4.6 |
| Join operations | Broadcast joins | Cutoff-range broadcast (`streaming/spark_products.py:read_archive`) and station catalog + station-weather mapping broadcast (`ml/features.py`) | Done (code; VM tests & evidence pending) | P5, P7.1 |
| | Sort-merge joins | PM2.5 history × weather history as-of join with `SortMergeJoin` plan assertion (`ml/features.py`) and join-strategy benchmark (`bench/run.py:joins`) | Done (code; VM tests & evidence pending) | P7.1, P8.2 |
| | Multiple-join optimization | PM2.5 + weather + catalog + labels feature join before/after filter-early + broadcast optimisation (`ml/features.py:build_features`, `plans.txt`) | Done (code; VM tests & evidence pending) | P7.1 |
| Performance optimization | Partition pruning and bucketing | Partitioned vs. unpartitioned date-range pruning, dynamic partition pruning on/off, and `bucketBy("station_id")` join without `Exchange` (`bench/generate.py`, `bench/run.py:{pruning,bucketing}`) | Done (code; VM tests & evidence pending) | P8.2 |
| | Caching and persistence | `persist(MEMORY_AND_DISK)` in batch/streaming plus `MEMORY_ONLY` vs. `MEMORY_AND_DISK` vs. none cold/warm timings and storage memory (`bench/run.py:caching`) | Done (code; VM tests & evidence pending) | P8.2 |
| | Query optimization and execution plans | `quality_batch --explain-path` plus AQE coalesce/skew join, broadcast threshold, Parquet `PushedFilters`, join strategies and shuffle partition sweep (`bench/run.py`, `bench/report.py`) | Done (code; VM tests & evidence pending) | P8.2 |
| Streaming processing | Structured Streaming, various output modes | Authoritative `foreachBatch` (`streaming/speed.py`) plus isolated diagnostic `append`, `update` and `complete` queries (`streaming/demos/output_modes.py`) | Done (code; VM tests & evidence pending) | P4, P4.6 |
| | Watermarking and late data | Diagnostic 1 h PM2.5 tumbling window with configurable `withWatermark`, `dropDuplicatesWithinWatermark`, and `numRowsDroppedByWatermark` (`streaming/demos/watermark.py`) | Done (code; VM tests & evidence pending) | P4.6 |
| | State management; exactly-once | Checkpoints, idempotent Mongo writes, `tests/test_speed_spark.py` crash/replay test (`streaming/speed.py`), plus `applyInPandasWithState` stateful flatline/spike monitor (`streaming/demos/stateful.py`) | Done (code; VM tests & cluster recovery pending) | P4, P4.6, P8.3 |
| Advanced analytics | Machine learning (MLlib) | Pooled `GBTRegressor` vs. persistence baseline, horizons 1–24 h, chronological splits, noise robustness, Mongo store & API routes (`ml/{train,predict,robustness}.py`, `database/forecasts.py`, `deploy/k3s/jobs/ml/`) | Done (code; VM tests & real-history run pending) | P7 |
| | Graph processing (GraphFrames) | Station graph from haversine grid bucketing + optional PM2.5 correlation; connected components, PageRank, triangle count (`bench/graph.py`, `deploy/k3s/jobs/graph/`) | Done (code; VM tests & cluster run pending) | P9 |
| | Statistics, time series | Flatline/spike warnings (`streaming/quality/warnings.py`), Spark per-station correlations/quantiles/autocorrelation (`ml/features.py:time_series_statistics`), and `percentile_approx`/rolling stats (`streaming/demos/advanced_agg.py`) | Done (code; VM tests & evidence pending) | P7.1, P4.6 |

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
| | Suitability for big data | Drafted in [report-draft.md](report-draft.md#1-suitability-for-big-data-4v-analysis) (volume, velocity, variety, veracity + scope caveats) | Partial (draft; add K3s numbers after P3.2/P8) |
| | Scope and limitations | [Architecture: scope and exclusions](architecture.md#exclusions) | Done |
| 2. Architecture and design | Overall Lambda architecture | [Architecture](architecture.md#data-flow) | Done |
| | Components and roles | [Architecture: ownership](architecture.md#ownership) | Done |
| | Data-flow and interaction diagrams | [Diagrams](diagrams/README.md) | Done; regenerate images once the design is final |
| 3. Implementation details | Source code with documentation | Repository and these docs | Partial; grows with each phase |
| | Environment-specific configuration | `config/`, `.env.example`, `deploy/azure/config.env.example`, `deploy/k3s/config/`, `deploy/k3s/overlays/single-node/`, `deploy/k3s/secrets/*.env.example` | Done |
| | Deployment strategy | [Deployment and operations](deployment.md) | Partial; scripts and runbook written, never run (P3.2) |
| | Monitoring setup | Chosen: metrics-server + Spark UI/History Server + `check-health.sh` and `collect-evidence.sh`; optional Prometheus/Grafana in `deploy/k3s/monitoring/` ([monitoring setup](deployment.md#monitoring-setup-what-exists)) | Partial; code written, cluster evidence pending |
| 4. Lessons learned | Lessons in the template below, across the 11 categories | Drafted in [report-draft.md](report-draft.md#2-lessons-learned-11-categories--draft) | Partial (draft; add cluster metrics after P1/P3.2–P9) |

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
