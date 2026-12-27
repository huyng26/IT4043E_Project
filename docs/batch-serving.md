# Batch rebuild and serving consistency

**Status: P5 code implemented and tested on synthetic input; not yet run on real
archive data, HDFS or Kubernetes.** The raw archive is P3, and the speed job that feeds the
speed side of the resolver is P4 (`streaming.speed`, code and tests written, pending VM
execution; see [streaming](streaming.md#speed-layer--p4)). This protocol is required
for a real Lambda Architecture; an offline script plus a streaming script is not enough.
[P5 implementation](#p5-implementation) says what the code does and where it is simpler
than, or different from, the general protocol below.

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

(P5 keeps this record rule-independent and stores the speed product inside it; see
[below](#p5-implementation).)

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

## P5 implementation

### Modules

| Module | Role |
| --- | --- |
| `streaming/products.py` | Reference product semantics in plain Python; reusable per key by P4 |
| `streaming/batch_input.py` | Validates the cutoff document and optional catalog/mapping/window |
| `streaming/spark_products.py` | The same products on Spark DataFrames |
| `streaming/quality_batch.py` | Batch job (any dataset); `streaming/live_batch.py` accepts live input only |
| `streaming/batch_admin.py` | Status, activate, rollback, promote, side-by-side compare |
| `database/products.py` | Product schema, generation lifecycle, active pointer |
| `database/serving.py` | `ServingResolver` and the writer-side functions for P4 |

### Run a batch

```sh
python -m streaming.quality_batch --archive-root <root> --cutoff-file cutoff.json \
    --output-path <root>/batch --database urban_air_quality_quality \
    --generation exp-2026-01-03a --rule-version rules-v2 \
    [--catalog-file catalog.json] [--mapping-file station-weather.json] \
    [--window-start <ISO hour> --window-end <ISO hour>] [--no-activate] [--explain-path plans.txt]
```

`--archive-root` and `--output-path` may be local or `hdfs://`. `--output-path` is a base root:
the job appends `<scope>/<run>/<rule>/<generation>`, and a path that already ends with those four
parts is used as given (the K3s Job passes the complete form); the cutoff, catalog and
mapping files are local to the driver. The master comes from `--master`, else
`SPARK_MASTER`, else spark-submit/spark-defaults. Exit 0: active (or built, with
`--no-activate`). Exit 3: validated, but another generation became active first; rerun
with a new name, or `batch_admin activate --expected <active>`. Other: failed. Rerunning
the same command after a crash resumes the same generation.

The job refuses an experiment cutoff with a live database, a live cutoff with an
experiment database, and either with a database already holding the other scope's
collections. It stops if a file checksum or record count, a record's scope or value
checksum differs, if copies of one broker record disagree, or if any offset of a cutoff
range is missing. Several epochs of one partition are separate ranges.

### Product decisions

- **Deliveries.** Archive copies collapse on the broker identity. In an experiment,
  republished copies collapse on the delivery ID: the lowest broker position wins, and a
  copy with other bytes is a `conflicting_redelivery`. Wrappers of other runs are skipped
  and counted.
- **PM2.5 hour.** Mean of usable winning sensor revisions. Other pollutants and
  non-hourly periods make no hour. An hour whose readings are all unusable is an explicit
  null row; `reason` lists the flags. `observation_count` counts winning readings
  received, usable or not.
- **Coverage.** Usable share of the catalog's expected hourly sensors at that station and
  hour, else null with `catalog_not_provided`, `station_not_in_catalog`,
  `cadence_unknown` or `no_expected_sensor`. Sensors of unknown cadence are left out of
  the denominator, as in `summarize_coverage`.
- **Warnings.** `spike`/`flatline` from warnings-v1; advisory. A correction can change
  later hours' warnings, but the dependency protocol fences only the hour's own values.
- **Weather.** One row per location/model/valid time with *every* vintage, so
  `available_before` is causal. The newest eligible vintage wins even if unusable.
- **Quality summary.** Counts per domain and hour. Accepted deliveries count in their
  event hour; quarantined ones have no trusted event time and count in the hour the
  broker received them. For a replayed experiment, query without a window to see all.
  PM2.5 coverage needs both a catalog and a window.
- **rules-v1** decides PM2.5 only; its generations hold no weather.
- `hourly_features` (Parquet only) joins PM2.5 with the *current* weather vintage. It is
  retrospective, so forecasting must select vintages itself.

### Generations

`building -> validated -> active`. A row's `_id` derives from the generation and key and
rows are insert-only, so a retry changes nothing and a differing row fails the build. A
resumed build gets a new owner token that fences the old attempt. Activation is a
compare-and-swap on the pointer's generation *and* revision, and refuses a generation
that covers less input than the active one.

Rollback is allowed when the target covers the active generation's cutoff, or when the
speed frontier covers it (every later change then has a dependency record, so the resolver
hides the target's outdated rows). **The second case needs `streaming.speed` to have run from the
earliest archived offset.**

Each rule version has its own pointer. The first activation of a scope/run promotes its
rule; switching afterwards is explicit:

1. Build the new version on the *same* cutoff with `--no-activate`.
2. `batch_admin compare --base <dir> --candidate <dir> --output-path <new dir>`: changed
   station-hours, and what the new rules decide about each delivery the old rules
   quarantined, rejected or could not process. This is the isolated quarantine
   reprocessing: Parquet only; stored decisions and serving state are not touched.
3. `batch_admin activate`, then `batch_admin promote --expected <old rule>`.

To undo: `batch_admin promote` back, while the old rule's generation still covers the
input.

### Resolver and dependency records

One `key_dependencies` document per changed key. It is **rule-independent** (a promotion
cannot hide a pending correction) and **contains the speed product** per rule version, so
"publish only if nothing changed" is one atomic update and no separate speed collection
exists.

| State of a key | Served |
| --- | --- |
| No dependency record; row in the active generation | Batch row |
| Nothing pending; cutoff and context versions cover the record | Batch row; no row means missing |
| Otherwise; speed product at the current `input_version`, and speed frontier ≥ batch cutoff | Speed row |
| Otherwise | `recomputing`, value null; never the old number |

The resolver reads dependencies, then rows, then dependencies again; a key that moved is
retried up to three times and then reported as `recomputing`. It only calls `find`, so a
read-only database user is enough. A cursor is bound to its generation: if another became
active the page is `status: "stale"` with no rows, and the client restarts. `latest`
searches back at most 2,400 hourly rows.

Response statuses: `ready`; `recomputing` (at least one row is); `empty` (active
generation, no rows); `unavailable` (no active generation); `failed` (the newest build
failed and none is active); `stale` (outdated cursor, or a summary older than the speed
frontier).

### What P4 does, and live serving before it runs

`streaming.speed` (`streaming/speed_core.py`) follows this for each decided record: `register_change` for every affected key **before** writing facts; write
facts; `mark_applied`; then `begin_recompute` (None while something is pending), read the
key's full current facts, build the product with `streaming.products`, `publish_speed`
(False: recompute). Call `advance_frontier` only after a *whole* micro-batch, from the
driver. It needs a run from the earliest archived offset, because the frontier claims a
complete prefix. The one exception is `streaming.speed_skip`, which loads the skipped facts
(see [streaming](streaming.md#skipping-a-backlog)). Catalog or mapping changes call `register_context_change`. `dirty_keys`
lists the work left after a crash.

`streaming.speed` calls these functions: each micro-batch registers, writes facts, marks applied,
recomputes the affected keys plus up to `--dirty-limit` dirty keys, publishes, then advances the
frontier from the driver. A PM2.5 change also registers the station's *later* hours that already
have a dependency record, because their spike/flatline warnings read earlier hours. Facts live in
`speed_facts` (insert-only, one row per decision) and products are always recomputed from all
stored facts of the key, never incrementally. **Before the speed job has run on a scope,
serving is batch-only:** `ready` means "as of the active generation's cutoff"; a correction
arriving later is invisible until the next batch. Present `generation_id` and `cutoff_id` as the
data's age.

### Tests

`test_products`, `test_generations` and `test_serving` need no services (the last two need
pymongo). `test_batch_spark` needs pyspark and Java 17; it skips without them, and its
publication tests skip without `TEST_MONGO_URI`. That variable also moves the generation
and serving tests onto a real server, where each test uses and drops a random database, so
point it only at a disposable one. Memory-limited run with the existing images:

```sh
docker network create --internal p5test
docker run -d --rm --name p5test-mongo --network p5test --memory 1g \
    --ulimit nofile=64000:64000 mongo:8.0 --wiredTigerCacheSizeGB 0.25
docker run --rm --network p5test --memory 2200m --security-opt label=disable \
    -v "$PWD":/work:ro -w /work/tests --tmpfs /tmp:size=1g,exec \
    -e PYTHONPATH=/work:/work/tests -e TEST_MONGO_URI=mongodb://p5test-mongo:27017 \
    -e PYSPARK_SUBMIT_ARGS="--driver-memory 1g pyspark-shell" urban-air-quality-spark:local \
    python -m unittest test_batch_spark test_generations test_serving test_products
docker rm -fv p5test-mongo; docker network rm p5test
```

| Required corner case | Test |
| --- | --- |
| Correction after cutoff, 40 → null | `ReconciliationTests.test_post_cutoff_correction_40_to_null`, `..._at_any_step_after_registration` |
| New correction during recompute | `test_old_recompute_cannot_publish`, `test_outdated_speed_product_is_not_served` |
| Fact written, product write fails | `test_failed_product_write_leaves_the_key_dirty` |
| Archive behind speed | `test_archive_behind_speed` |
| Batch ahead of speed | `test_batch_ahead_of_speed`, `test_batch_covering_a_pending_change_waits_for_it` |
| Vintage after the origin | `test_weather_vintage_after_the_origin_is_excluded` |
| Catalog/mapping change | `test_catalog_change_recomputes_affected_keys`, `test_weather_mapping_change_recomputes` |
| Job dies before the pointer update | `test_interrupted_build_keeps_the_previous_generation`, Spark `test_interrupted_publication_...` |
| Pointer race | `test_concurrent_generations_have_one_winner`, `test_first_publication_race`, Spark `test_losing_build_...` |
| New rule version | `test_new_rule_version_is_separate_until_promoted`, Spark `test_rule_comparison_...` |
| Same records twice | `test_order_and_duplicates_do_not_matter`, `test_same_content_published_twice_...` |

The speed-side cases above call the writer functions directly. `tests/test_speed_core.py` and
`tests/test_speed_spark.py` run the speed job's engine and its Spark stages against them (fakes
only; no real MongoDB, Kafka or cluster run yet).

## Retention and recovery

Keep raw manifests/files and catalog versions needed by retained generations,
experiments and models. Keep speed state until a validated batch covers its inputs
and no unresolved invalidations exist. Deleting Kafka data requires sufficient
archive coverage and a tested replay path; elapsed retention alone is not proof.

Recovery starts from the last committed archive/checkpoint and replays idempotently.
Document RPO/RTO measurements from actual failures; the two-node system is not HA.
See [operations](deployment.md#operations) and [evaluation](evaluation.md).
