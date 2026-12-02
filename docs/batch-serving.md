# Batch rebuild and serving consistency

**Status: target P3–P5.** `streaming/quality_batch.py` is currently a placeholder.
This protocol is required for a real Lambda Architecture; an offline script plus
a streaming script is not enough.

## Committed raw archive

Persist every source/experiment Kafka record, including invalid bytes. Record
cluster/dataset/topic/partition/offset, key/value bytes, headers, broker timestamp,
capture time and checksums. Store binary data losslessly, for example as binary
columns in Parquet; normalized JSON is not a replacement for raw bytes.

Proposed layout:

```text
/raw/<dataset>/<run-or-live>/<topic>/date=<ingestion-date>/...
/archive-manifests/<dataset>/<run-or-live>/<manifest-id>.json
/checkpoints/<query>/<dataset>/<run-or-live>/<version>/
/batch/<dataset>/<run-or-live>/<rule>/<generation>/
/models/<model-version>/
```

Paths are targets, not currently created resources. Ingestion-date partitions
support raw transport recovery; derived products may partition by event date.

An archive commit references closed, checksummed, renamed files and the exact
contiguous offset ranges they contain. Publish a manifest only after every file
is durable. A single coordinator per archive namespace uses compare-and-swap/
generation fencing to prevent concurrent manifests overwriting progress.

Offsets are **inclusive** in manifests: a cutoff C[p] means every required record
through C[p] in partition p has been archived. Record partition start offsets and
topic identity. Detect missing/expired ranges; do not pretend a new earliest
offset means the older data never existed. Topic recreation requires a new
identity/epoch, not reuse of old offsets.

Kafka delivery is at least once. Duplicate archived rows are collapsed by stable
broker-coordinate identity. A retry after file rename may leave an orphan file;
read only committed manifests and clean orphans only after a retention review.
Do not delete files simply because a streaming checkpoint advanced.

## Batch input snapshot

Freeze a manifest containing:

- Dataset/run/mode, rule and schema versions.
- Archive manifest ID and topic/partition cutoff vector.
- Included catalog/mapping version, timezone/cadence policy and window.
- Record/file checksums, expected counts and job/code version.
- Input availability policy for weather and feature generation.

Read all relevant revisions up to the cutoff. Resolve corrections before usability
filtering and before window aggregation. Filtering raw data only by recent
ingestion date can lose an older event's correction or prerequisite history.
Derived incremental optimization is allowed only after equivalence tests.

A committed cutoff establishes archive completeness, not quality completeness.
Malformed records still count as archived inputs and produce rejections/decisions.

## Generation publication

1. Allocate a unique generation ID in building state.
2. Compute facts/products/quality summaries under the frozen input manifest.
3. Write immutable generation rows, including explicit null/unusable results.
4. Validate expected partitions/counts, hashes, coverage and semantic parity.
5. Mark the generation validated.
6. Atomically compare-and-swap the active pointer from the expected previous
   generation to the validated generation, with compatible scope/rule version.
7. Retain prior generations for reproducibility and rollback.

The active pointer contains generation ID, manifest hash, cutoff, rules and status.
Readers fetch one pointer per logical request/page sequence. Never update an
active generation in place. A failed/partial build leaves the prior pointer intact.
Concurrent publication losers must re-evaluate; last-writer-wins is insufficient.

No distributed transaction spans Kafka, HDFS and MongoDB. Correctness comes from
immutable artifacts, idempotent keys and fenced state transitions.

## Per-key dependency versions

Each affected product key has a durable dependency record:

```text
key, scope, run_id, rule_version
input_version
applied_frontier_by_partition
catalog_version, mapping_version
dirty
published_speed_version
```

The frontier is a verified contiguous **applied** prefix, not the maximum offset
seen. Parallel executor writes can finish out of order. Advance a partition's
applied frontier only after all preceding writes and affected-key invalidations
succeed. Coordinate this with completed microbatch receipts/control state.

For each input update, register a durable pending change/dirty marker before a
previously served value could be considered current. Apply facts idempotently,
then mark that input applied. If a crash occurs between these steps, the key
remains dirty and is retried. Do not claim that separate fact/version writes are
atomic; implement an idempotent change journal or an equivalent tested protocol.

A recompute reads a complete fact view for a captured dependency version. If
facts can change while it reads, verify the version before publication and retry
on mismatch. The version protocol must also fence in-progress fact mutations:
a pending update makes the view ineligible even before its final version advances.

Publish a speed product only with an atomic condition that its captured version
is still current and no relevant pending changes exist. This prevents an older
slow recomputation from replacing newer output.

Weather/catalog changes invalidate their dependent keys too. A station-weather
mapping change is not merely a UI metadata update.

## Resolver algorithm

For each key in a request:

1. Read the active batch generation and current key dependency state.
2. Determine whether that generation covers all applied dependencies of the key,
   including catalog/mapping versions and relevant partition offsets.
3. If fully covered and no pending invalidation exists, select the batch result.
   A missing row in a validated complete generation means missing data, not
   permission to find a non-null value in an older generation.
4. Otherwise select the speed result only if it matches the current complete
   dependency version and covers at least the required batch/base inputs.
5. If neither is eligible, return `recomputing` or explicitly stale data with its
   old version and age; never represent it as current.
6. Recheck the key version/pending marker before returning. Retry or mark stale
   if an update raced the read.

A response is consistent with the captured dependency version, not a promise
that no event can arrive immediately afterwards. Historical pages carry generation/
version context; clients restart pagination if that snapshot is no longer valid.

Do not add speed and batch averages. Speed recomputes a complete affected key
from authoritative current facts, or combines sufficient statistics under an
explicitly tested delta protocol. The initial implementation uses full per-key
recompute for simplicity.

## Required corner cases

| Case | Required result |
| --- | --- |
| Correction after batch cutoff changes 40 to null | Dirty/invalidation then current null; never old 40 |
| New correction arrives during speed recompute | Old recompute cannot publish as current |
| Fact write succeeds but product write fails | Dirty state persists; retry repairs it |
| Archive query is behind speed | Batch uses smaller archive cutoff; speed remains authoritative where newer |
| Batch includes offsets not yet applied by speed | Serve only when dependency reconciliation establishes safe coverage; otherwise pending |
| Weather vintage arrives after forecast origin | Excluded from that origin's causal features |
| Catalog mapping changes | Recompute affected dependencies; no silently mixed versions |
| Batch job dies before pointer update | Previous generation remains active |
| Pointer update races another generation | CAS winner only; loser revalidates |
| New rule version | Separate namespace and explicit promotion |
| Same records published twice | Extra receipts, unchanged logical facts/products |

## Retention and recovery

Keep raw manifests/files and catalog versions needed by retained generations,
experiments and models. Keep speed state until a validated batch covers its inputs
and no unresolved invalidations exist. Deleting Kafka data requires sufficient
archive coverage and a tested replay path; elapsed retention alone is not proof.

Recovery starts from the last committed archive/checkpoint and replays idempotently.
Document RPO/RTO measurements from actual failures; the two-node system is not HA.
See [operations](operations.md) and [evaluation](evaluation.md).
