# Validation and assessment evidence

This document defines what proves a phase, not just what tools are installed.
The course's own requirements and their coverage are in
[course requirements](course-requirements.md).

## Test levels

| Level | Proves | Does not prove |
| --- | --- | --- |
| Unit | Pure rules, identities, deterministic faults and arithmetic | External-service behavior |
| Contract | Schema/version compatibility, fixture round trips, API meaning | Deployment health |
| Real-service integration | Kafka/Spark/HDFS/Mongo interaction and partial failure | Capacity on different hardware |
| Kubernetes acceptance | Actual pod distribution, persistence and recovery | Production HA |
| Experiment evaluation | Quality effects on a frozen labeled experiment | Real-world fault prevalence |
| Forecast evaluation | Chronological error/coverage under declared availability | Guaranteed future accuracy |

Existing tests are primarily unit/contract tests and many use fakes. P3 adds a
real integration harness with explicit prerequisites, isolated data and teardown.
Skipped tests must include a reason and cannot satisfy a required phase gate.

## Phase evidence matrix

| Phase | Required evidence |
| --- | --- |
| P0 | Commit/environment, baseline commands/results/skips, contract ledger |
| P1 | Snapshot/catalog hashes, both-domain counts, coverage and weather availability |
| P2 | Fault fixtures, reproducibility, controls, repair/loss/false-positive reports |
| P3 | Node/pod placement, real executors, HDFS replicas, archive checksums and crash recovery |
| P4 | Local/Spark parity, correction/duplicate tests, dirty-key retries, latency |
| P5 | Fixed-cutoff parity, safe publication, invalidation and read-race tests |
| P6 | API schema/contracts, UI workflows and scope isolation |
| P7 | Splits, feature lineage, model card, per-horizon persistence comparison |
| P8 | Reproducible demo, benchmark, recovery, cost and shutdown evidence |
| P9 | Optional graph inputs/edges/algorithm/output and interpretation |

## Quality metrics

For each domain/variable/fault, report eligible, selected, emitted and assessed
counts. Precision = TP/(TP+FP), recall = TP/(TP+FN), with null and reason for zero
denominators. Natural defects are separate from injected-label scoring.

Deterministic representation repair is compared with independently specified
canonical values/identities, usually tolerance 1e-9. Destructive faults should
produce explicit missing/unusable outputs and explain lost coverage; they should
not receive repair credit for inventing an answer.

Report valid-control false positives, unexplained changes, duplicates collapsed,
invalidating corrections, coverage loss/gain, aggregate error and statistical
warning behavior. A delay has no necessary content-level detection signal;
assess ordering/timeliness rather than inventing a detection score.

Flatline/spike warning quality is measured, not required to score 1.0. Fault
selection must exercise the scenario; zero eligible mutations is not a pass.

## Semantic parity

Compare local, speed and batch at equivalent candidate-input coverage, rule,
catalog/mapping and availability policy. Compare identities, current revisions,
values, flags, usability, coverage and aggregate counts. Kafka offsets and
processing timestamps may differ across transport reproductions and are not
semantic equality fields.

For speed/batch comparison, freeze a common archive cutoff and wait for complete
applied state. Do not compare a newer speed result with an older batch result and
call a legitimate correction a discrepancy.

Test order permutations, repeated publications, duplicate revisions, unusable
corrections, malformed payloads, partial weather rows and missing expectations.

## Failure injection

Inject crashes at outbox ACK bookkeeping, executor-partition writes, raw file/
manifest commit, speed product publication and batch pointer publication. Save
before/after coordinates, decisions, current facts and product versions.

Required outcomes: no lost acknowledged input within retained recovery coverage,
no duplicate logical contributions, no partial batch generation visible and no
revival of invalidated values. Record actual recovery time and any unrecoverable
window; do not claim an untested exactly-once guarantee.

## Spark coursework coverage

The course's Spark skill list, where each skill is demonstrated, its status and the
evidence rules are in [course requirements](course-requirements.md#spark-skills).

## Performance protocol

Start at 100,000 events, then 1 million; 5 million is optional after capacity review.
Use an isolated labeled synthetic expansion with stable IDs and known duplicate/
correction rates. Never mix benchmark expansion into live facts or model targets.

Record input bytes/rate, domains, partitions, record sizes, corruption mix,
hardware, resource requests/limits, trigger settings, cold/warm cache, archive
throughput/lag, publication-to-serving p50/p95/max, batch duration, shuffle/spill,
scanned files/bytes and peak memory/disk.

The initial p95 target is below two minutes under the declared workload. Report
startup and steady-state separately, queueing explicitly, and source publication
age separately from pipeline processing latency.

Run repeated measurements where practical and report variability; do not extrapolate
a tiny fixture to global scale. A slower optimization is a valid measured finding.

## Evidence artifact manifest

Each report records task/phase, commit, dirty-tree status, image/dependency versions,
command, UTC start/end, config/snapshot hashes, scope/run/rules, hardware, result,
skips, known limitations and hashes/locations of associated artifacts.

Generated evidence belongs under ignored outputs, with small sanitized summaries
and an index retained for collaboration. Historical reports stay labeled historical.
No screenshot alone proves data correctness or recovery.

## Final acceptance

The demo must cover both domains, normal/noisy comparison, deterministic repair,
destructive loss, correction-to-null, stream restart, archive replay, batch
publication, per-key serving selection and forecasting with availability checks.

All required gates must have evidence or an explicit unresolved blocker.
Do not count a placeholder API, local-only Spark, retrospective weather mislabeled
causal, or an installation screenshot as completed core functionality.
