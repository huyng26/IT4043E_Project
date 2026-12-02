# Operations and recovery

**Current local commands** are in [collectors](collectors.md),
[streaming](streaming.md) and [quality handoff](quality-handoff.md).
The Kubernetes procedures below are target runbooks; P3/P8 must replace abstract
steps with tested deployment-specific commands and evidence.

## Before every session

Record commit/image versions, config hashes, dataset/run IDs, active rule and
generation, last successful checkpoints and previous session cost. Verify access
to secrets without printing them.

Check available disk, expected source/API budget, Kafka earliest/latest offsets,
archive committed ranges and pending dirty keys. If Kafka has expired a needed
range, stop normal recovery and use the archived replay procedure; do not reset
to latest and claim completeness.

## Target operating cadence

| Work | Initial schedule | Constraint |
| --- | --- | --- |
| Collection | Existing configured source schedules while online | Bounded profile and shared quotas |
| Speed | 30-second trigger | Tune against measured lag and batch duration |
| Archive | Up to 60-second commit cycle | Independent progress; never advance across gaps |
| Recent batch | Reconcile recent seven days at the end of a session | Read complete prerequisite revision/context history |
| Full batch | On snapshot/rule change and before final evaluation | Run within the session, not an unattended nightly assumption |
| Forecast inference | Hourly while online, after eligible products are ready | No predictions claimed during unavailable periods |
| Training | On a new approved feature/split snapshot | On demand; do not retrain on each replay |
| Dashboard refresh | About 30 seconds while open | Bounded queries; cancel stale requests |

Initial source-stale threshold is the greater of two hours and three known reporting
intervals. If cadence is unknown, expose source age and unknown freshness policy.
Planned offline hours are visible availability gaps, not source failures or a 24/7
service guarantee. These schedules are targets to implement and measure.

## Startup order — target

1. Start the K3s server VM, then the agent; confirm both nodes Ready.
2. Confirm attached data disks and persistent-volume node bindings.
3. Start/check MongoDB, Kafka, NameNode and DataNodes; verify expected data IDs,
   topic identities and HDFS block health.
4. Initialize schemas/topics idempotently, without formatting existing storage.
5. Start archive and speed consumers with their original compatible checkpoints.
6. Resume collector/publisher and allow durable backlogs to drain.
7. Start API/UI; readiness stays false or degraded until required state is usable.
8. Save offset/lag/coverage evidence and begin the bounded replay/demo.

Never format the NameNode on each startup. Never discard a checkpoint merely
because a job is slow. Keep live and experiment namespaces explicit in commands.

## Planned stop and deallocate — target

1. Stop new replay submissions and collector scheduling/publication gracefully.
2. Wait for in-flight requests/outbox ACK bookkeeping to settle; record remaining
   pending work if the window is too short to drain.
3. Let archive/speed consumers catch up to a recorded frontier where feasible.
   Save each query's independent progress and dirty-key backlog.
4. Stop Spark jobs at a checkpoint boundary; finish or abort uncommitted batch
   builds without changing the active pointer.
5. Save manifests, NameNode metadata backup, relevant MongoDB backup and evidence.
6. Stop workloads/data services cleanly, then deallocate both VMs.
7. Verify Azure reports deallocated, record the timestamp, and project retained
   disk/IP charges. Guest shutdown alone is insufficient.

Retain disks for the next session. Deleting volumes/resources is a separate,
explicitly reviewed cleanup action after backups are verified.

## Recovery matrix

| Failure | Recovery | Evidence |
| --- | --- | --- |
| Collector dies before staging completes | Recover captured response with original provenance | Stable outbox IDs, no skipped page |
| Kafka ACK succeeds before outbox update | Republish; downstream deduplicates | Extra receipt, unchanged logical fact |
| Spark dies after partial Mongo writes | Restart same checkpoint and retry idempotently | No duplicate mean/count; corrections retained |
| Rejection write fails | Fail batch and retry | Raw invalid input eventually retained |
| Archiver dies before commit | Ignore incomplete/orphan files; replay needed offsets | Complete contiguous committed ranges |
| Batch dies during build | Keep old active generation | No partial generation visible |
| Batch pointer CAS loses | Revalidate against current pointer | One valid published generation |
| Key changes during recompute | Keep dirty; discard stale publication and retry | No old value revival |
| DataNode unavailable | Restore node/storage; inspect block health | Replication restored, checksums match |
| NameNode/Mongo/control-plane node lost | Restore verified backups and reconcile raw archive | Measured recovery window and disclosed loss |
| Kafka retention gap | Replay archived range into explicit recovery namespace | Original coordinates/provenance retained |
| Cost forecast exceeds ceiling | Stop/deallocate; continue locally | Remaining retained-resource cost recorded |

A two-node cluster cannot guarantee service continuity during node loss. Report
measured RPO/RTO; never substitute HDFS replication for a full recovery test.

## Rule upgrade and quarantine replay — target

Freeze candidate raw inputs and legitimate catalog context. Create a new rule
namespace/checkpoint/generation, reprocess, and compare outputs with the old rule.
Keep quarantine reasons and raw references inspectable. Promote only validated
results; do not mutate historical decisions or allow a new rule to read fault labels.

## Monitoring minimum

Track source age, collector backlog/oldest due job, API deferrals, outbox pending
count, Kafka lag, archive lag/committed gaps, Spark duration/retries, dirty-key age,
coverage, rejection/quarantine reasons, HDFS health, node memory/disk and daily cost.

Unknown coverage and idle/no-input periods are explicit states. A fast empty
microbatch does not prove fresh source data.

## Evidence and backups

Use ignored `data/outputs/evidence/<phase>/<run-id>/` for generated logs/reports.
Each artifact records commit, versions, command, timestamps, dataset/config hashes,
hardware, result, limitations and artifact hash. Keep a sanitized index with the
release and export large artifacts to approved team storage.

Before final teardown, verify a restore/readback of essential raw snapshots,
catalog/mappings, manifests, model artifacts and reports. Retention charges
continue after deallocation; decide how long to keep disks and IPs.

## Release reproducibility checklist

A teammate should be able to install dependencies, run unit tests, build images,
initialize a clean deployment, import the frozen sample, reproduce normal/noisy
runs, observe a correction and batch publication, query forecasts, recover a
stopped job and shut down within the operating schedule.

Record missing commands as pending implementation. Do not add fictional
`make deploy` or similar commands to the README before they exist.
