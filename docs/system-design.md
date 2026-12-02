# System design

**Status: target design.** See [current state](current-state.md) for implementation.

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
