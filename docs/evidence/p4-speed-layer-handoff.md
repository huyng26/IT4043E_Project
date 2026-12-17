# P4 — Distributed speed layer and hourly speed products (handoff)

**Branch / base commit:** `huyng26/p4-speed-layer`, based on `0065e1b` (`docs/consolidate-and-requirements`). Uncommitted in worktree.

**Scope & verification status:** Code, Kubernetes manifests, documentation and unit/Spark fake-store tests are written. Per standing rule on this authoring host (no local data/Spark/unittest execution), **no unit tests, Spark tests, containers, or cluster workloads were executed here** — only static syntax checks (`python3 -m py_compile`) and YAML parsing/static inspection ran. Every test suite below is marked **NOT RUN** with exact commands to execute on Node A / Azure VMs. **The P4 gate remains open** until tests and real Kafka/Spark/HDFS/MongoDB runs pass on the cluster.

---

## Implemented behavior

| Area | Implementation |
| --- | --- |
| **P4.1 — One engine, two scopes & exact topic allowlist** | `streaming/quality/contracts_v2.py` defines the single `EXPERIMENT_TOPICS = ("quality_replay_raw", "quality_replay_normal", "quality_replay_noisy")`, `TOPIC_WRAPPER_VERSIONS`, and `check_experiment_topics()`. `streaming/products.py`, `streaming/quality_replay.py`, `streaming/quality_spark.py`, `streaming/speed_core.py`, and `streaming/speed.py` all use exact matching (no prefix matching anywhere). Live scope subscribes to `air_quality_raw`, `weather_raw`, `air_quality_latest`, `source_catalog` (retaining strict `EventProcessor` projections and raw `stream_rejections` while computing speed products via shared `decide_record` / `rules-v2`); experiment scope subscribes to exact members of `EXPERIMENT_TOPICS` in a guarded experiment DB (`check_product_database` / `check_experiment_database`). |
| **P4.2 — Decisions, facts & change journal** | `database/speed.py` (`SPEED_SCHEMA_VERSION = 1`) creates `speed_facts` (no TTL, insert-only canonical decision JSON), `speed_batches` (metrics, 14-day TTL on `created_at`), `speed_rejections` (experiment `rule_error`), and `experiment_runs` (immutable run catalog). For every product key a decision affects (plus downstream PM2.5 hours within 24 h for `warnings-v1`), `streaming/speed_core.py` calls `database.serving.register_change` **before** inserting the immutable `speed_facts` row, then `mark_applied`. Experiment scope also stores `quality_decisions`, `quality_receipts`, and `quality_rejections` (keeping the v1 decision shape for wrapper v1 + `rules-v1`). |
| **P4.3 — Distributed hourly PM2.5 & weather products** | `streaming/speed.py` runs `foreachBatch` in three Spark stages: (1) `mapPartitions(ingest_partition)` decides and writes facts on executors, emitting only bounded per-partition metrics and affected key tuples; (2) `reduceByKey(oldest)` merges affected keys with up to `--dirty-limit` dirty keys, and `mapPartitions(recompute_partition)` recomputes each key from complete stored facts via `pm25_hour_product` / `weather_product` (with 24 h `warnings-v1` lookback and optional `--catalog-file`); (3) driver calls `advance_frontier`, records `speed_batches`, and updates control state. No full-batch `collect()`. |
| **P4.4 — Guarded publication, nulls & dirty retry** | `recompute_key` calls `begin_recompute` (returning `pending` if changes are unapplied), checks `catalog_version` (registering a context change if needed), recomputes from all stored facts, and publishes via `publish_speed` (refusing if `input_version` moved; up to 3 attempts before returning `retry_stale` and leaving the key dirty). Unusable hours publish explicit null rows with quality reasons; dirty keys are retried on the next batch. |
| **P4.5 — Metrics & monitoring compatibility** | One `speed_batches` document per micro-batch plus one JSON stdout line (`"event": "speed_batch"`). `_id` is a BSON `ObjectId` (for Worker 5's `check-health.sh` / `pipeline_exporter.py` staleness checks) with a unique `batch_key` (`"<query>|<checkpoint_version>|<batch_id>"`) so retries update metrics and increment `attempts` without changing `_id`. Tracks `input_rows`, `outcomes`, `decisions`, `duplicates`, `projection_rejections`, `facts_written`, `not_hourly`, `keys` (`affected`, `dirty_retried`, `recomputed`, `published`, `retry_stale`, `pending`, `failed`), `dirty_backlog`, `max_source_age_seconds`, `max_processing_lag_seconds`, `mean_processing_lag_seconds`, `offsets`, `duration_seconds`. |
| **P5/P6 experiment demo & batch path fixes** | `streaming/speed_core.py` writes immutable `experiment_runs` (from the first valid wrapper, even if quarantined) and minimal stationary PM2.5 `stations` / `station_weather` rows read by `api/repository.py`; `streaming/run_admin.py` (`register-run`) also registers both paired modes and catalog/mappings from `run.json` without reading evaluator labels. No edit to `api/repository.py` was required (zero conflict with Worker 3). `streaming/quality_batch.py` `output_directory()` accepts either a base root or an already-suffixed `<scope>/<run>/<rule>/<generation>` path without double-nesting. |
| **Kubernetes manifests** | `deploy/k3s/spark-speed.yaml` runs `streaming.speed --scope=live` (client mode, 2 executors via `spark-config`, `STREAMING_CHECKPOINT_LOCATION` set to `hdfs://hdfs-namenode:8020/urban-air/checkpoints/speed/live/live/v2`, UI port `4040`, label `app.kubernetes.io/name: spark-speed`, leaving the old `v1` checkpoint untouched). `deploy/k3s/jobs/speed-experiment/` adds a bounded `--available-now` experiment Job compatible with `deploy/k3s/scripts/run-job.sh`, mounting `spark-config` for History Server event logs and using label `app.kubernetes.io/name: speed-experiment`. |

---

## Files added and changed

### Added
- `database/speed.py` — speed-layer collections (`speed_facts`, `speed_batches` with `ObjectId` `_id` + unique `batch_key`, `speed_rejections`, `experiment_runs`), strict validators, indexes (TTL on `speed_batches.created_at` only), fact/dependency queries, run/station registration.
- `streaming/speed_core.py` — pure-Python speed engine (`SpeedConfig`, `Ingestor`, `ingest_partition`, `compute_product`, `recompute_key`, `recompute_partition`, `finalize_batch`, `run_batch`, `log_line`).
- `streaming/speed.py` — Spark Structured Streaming driver (`foreachBatch` distributed stages, CLI, `STREAMING_CHECKPOINT_LOCATION` support for live, topic-epoch verification, checkpoint layout).
- `streaming/run_admin.py` — `register-run` CLI for immutable `experiment_runs` and experiment station catalog registration from `run.json` + optional catalog/mapping files.
- `deploy/k3s/jobs/speed-experiment/job.yaml` — bounded `--available-now` K3s Job for one experiment run.
- `deploy/k3s/jobs/speed-experiment/kustomization.yaml` — kustomization with `speed-experiment-params` (`RUN_ID`, `TOPICS`, `RULE_VERSION`).
- `tests/speed_support.py` — shared Kafka-row helpers, `FakeRepository`, and file-locked `SharedDatabase` / `SharedRepositoryFactory` for multi-process Spark executor tests.
- `tests/test_speed_core.py` — pure-Python engine tests (topic allowlist, batch output-path fix, `run_admin`, batch-reference parity, order/partition/micro-batch invariance, null & late warning corrections, partial weather, coverage, duplicates, partial-write recovery, concurrent recompute guard, serving resolver integration, `speed_batches` ObjectId/TTL/lag metrics, experiment scope & API repository readback, database isolation).
- `tests/test_speed_spark.py` — Spark `foreachBatch` & Structured Streaming tests (parity vs batch reference and local engine, resolver handoff after batch cutoff, experiment scope, batch replay idempotency, mid-batch crash/retry, full file-stream checkpoint crash/restart).
- `tests/test_jobs_speed.py` — static manifest tests for `deploy/k3s/spark-speed.yaml` and `deploy/k3s/jobs/speed-experiment/`.
- `docs/evidence/p4-speed-layer-handoff.md` — this handoff.

### Modified
- `streaming/quality/contracts_v2.py` — added `EXPERIMENT_TOPICS`, `TOPIC_WRAPPER_VERSIONS`, `check_experiment_topics()`.
- `streaming/products.py` — imports `EXPERIMENT_TOPICS` from `streaming.quality.contracts_v2`.
- `streaming/quality_replay.py` — tightened v1 `publish_replay` topic check to exact `REPLAY_TOPIC`.
- `streaming/quality_spark.py` — tightened v1 `validate_args` topic check to exact `REPLAY_TOPIC`.
- `streaming/quality_batch.py` — made `output_directory()` idempotent when given an already-suffixed `<scope>/<run>/<rule>/<generation>` path.
- `deploy/k3s/spark-speed.yaml` — switched driver module to `streaming.speed --scope=live` and bumped `STREAMING_CHECKPOINT_LOCATION` to `.../checkpoints/speed/live/live/v2` (retaining UI port `4040` and `app.kubernetes.io/name: spark-speed`).
- `tests/fake_mongo.py` — added `sort(field, direction)` single-field signature and `FakeCollection.distinct()`.
- `docs/streaming.md` — documented P4 speed layer, exact topic allowlist, `speed_batches` metrics schema, and cluster commands (left the end of the file open for Worker 2's P4.6 section).
- `docs/batch-serving.md` — updated P4 speed integration notes and `output_directory` behavior.
- `docs/data-contracts.md` — documented speed schema v1 collections (`speed_facts`, `speed_batches`, `speed_rejections`, `experiment_runs`).

*Shared files untouched (per ownership boundaries):* `api/repository.py`, `deploy/k3s/kustomization.yaml`, `deploy/k3s/config/*`, `deploy/k3s/scripts/*`, `deploy/docker/*`, `docs/current-state.md`, `docs/course-requirements.md`, `docs/implementation-plan.md`, `docs/README.md`, `README.md`, `CONTRIBUTE.md`.

---

## Course requirements coverage (`docs/course-requirements.md`)

| Requirement row | Code surface (file + function) | Evidence produced on cluster run & where saved |
| --- | --- | --- |
| **General: Lambda architecture (speed layer)** | `streaming/speed.py` (`main`, `process_batch`), `streaming/speed_core.py` (`Ingestor`, `recompute_key`, `finalize_batch`), `database/speed.py` (`initialize_speed`, `insert_fact`, `record_batch`), `database/serving.py` (`ServingResolver` reads `key_dependencies` / `speed_frontiers`) | Live and experiment hourly PM2.5 + weather speed products in MongoDB `key_dependencies.speed.rules-v2` and frontiers in `speed_frontiers`; API `/api/v1/stations/{id}/history` showing `execution: "batch"` up to the active cutoff and `execution: "speed"` after it; save JSON response + MongoDB query output under `data/outputs/evidence/p4/<run-id>/`. |
| **General: End-to-end pipeline (speed stage)** | `deploy/k3s/spark-speed.yaml`, `deploy/k3s/jobs/speed-experiment/`, `streaming/speed.py`, `streaming/run_admin.py` | Continuous Kafka → Spark (2 executors across Node A & Node B) → MongoDB `speed_facts` / `key_dependencies` / `speed_batches` → FastAPI → React dashboard. Save `kubectl -n urban-air get pods -l spark-role=executor -o wide`, `speed_batches` JSON log lines, and API responses under `data/outputs/evidence/p4/<run-id>/`. |
| **Spark skills — Streaming processing: State management; exactly-once (results)** | `streaming/speed.py` (`checkpoint_path`, `process_batch`), `streaming/speed_core.py` (`Ingestor._apply`, `recompute_key`), `tests/test_speed_spark.py` (`RecoveryTests.test_streaming_query_crashes_and_restarts_from_its_checkpoint`, `test_crash_in_the_middle_of_a_batch_then_retry`, `test_replayed_micro_batch_changes_no_logical_count`) | HDFS checkpoints at `hdfs://hdfs-namenode:8020/urban-air/checkpoints/speed/<scope>/<run>/<version>/`; idempotent `speed_facts` inserts, guarded `publish_speed`, monotonic `speed_frontiers`, and Spark crash/replay test output proving identical logical counts and products before/after failure. Save test output and cluster pod-kill restart logs under `data/outputs/evidence/p4/<run-id>/`. |
| **Data Processing lesson material (executor-partition writes)** | `streaming/speed.py` (`process_batch` using `mapPartitions(ingest_partition)` + `reduceByKey(oldest)` + `mapPartitions(recompute_partition)` + `persist(MEMORY_AND_DISK)`/`unpersist()`) | Spark UI (port `4040`) and History Server event logs (`hdfs://hdfs-namenode:8020/urban-air/spark-events/`) showing distributed tasks across both executor pods and bounded driver metadata (no full-dataset `collect()`). |

---

## Verification performed locally & VM test commands

### Ran locally (static checks only)
- `python3 -m py_compile` on every added/modified Python file (`database/speed.py`, `streaming/speed_core.py`, `streaming/speed.py`, `streaming/run_admin.py`, `streaming/products.py`, `streaming/quality/contracts_v2.py`, `streaming/quality_batch.py`, `streaming/quality_replay.py`, `streaming/quality_spark.py`, `tests/fake_mongo.py`, `tests/speed_support.py`, `tests/test_jobs_speed.py`, `tests/test_speed_core.py`, `tests/test_speed_spark.py`): **PASS (exit 0)**.
- YAML parse check on `deploy/k3s/spark-speed.yaml`, `deploy/k3s/jobs/speed-experiment/job.yaml`, `deploy/k3s/jobs/speed-experiment/kustomization.yaml`: **PASS (exit 0)**.

### Test suites — **NOT RUN locally** (run on Node A / Azure VM)

```sh
# 1. Pure-Python / no-extras suite (host Python on VM)
python3 -m unittest discover -s tests -v

# 2. Speed core, manifest, deploy, quality transport, and API contract tests (with pymongo/PyYAML/FastAPI)
python3 -m unittest \
  tests.test_speed_core \
  tests.test_jobs_speed \
  tests.test_deploy \
  tests.test_api_core \
  tests.test_api_routes \
  tests.test_quality_transport \
  tests.test_quality_replay \
  tests.test_products \
  tests.test_generations \
  tests.test_serving -v

# 3. Spark speed + batch parity tests inside the Spark image (with Java 17, PySpark 3.5.8, pymongo)
docker run --rm --memory 1800m -v "$PWD":/src:ro -w /src \
  -e PYTHONPATH=/src:/src/tests \
  urban-air-quality-spark-k8s:local \
  python -m unittest tests.test_speed_core tests.test_speed_spark tests.test_batch_spark tests.test_jobs_speed -v

# 4. Optional: real disposable MongoDB validation (strict $jsonSchema validator check on speed_batches ObjectId, speed_facts, experiment_runs)
#    Point TEST_MONGO_URI ONLY at a disposable MongoDB container, never live data.
docker network create --internal p4test
docker run -d --rm --name p4test-mongo --network p4test --memory 1g \
  --ulimit nofile=64000:64000 mongo:8.0 --wiredTigerCacheSizeGB 0.25
docker run --rm --network p4test --memory 1800m -v "$PWD":/src:ro -w /src \
  -e PYTHONPATH=/src:/src/tests -e TEST_MONGO_URI=mongodb://p4test-mongo:27017 \
  urban-air-quality-spark-k8s:local \
  python -m unittest tests.test_speed_core tests.test_generations tests.test_serving -v
docker rm -fv p4test-mongo && docker network rm p4test
```

---

## Exact cluster commands (`kubectl` / `run-job.sh`)

```sh
# 1. Deploy / update the live speed layer (uses STREAMING_CHECKPOINT_LOCATION=.../checkpoints/speed/live/live/v2)
kubectl apply -k deploy/k3s
kubectl -n urban-air rollout status deployment/spark-speed --timeout=5m
kubectl -n urban-air get pods -l spark-role=executor -o wide
kubectl -n urban-air logs deployment/spark-speed -f | grep '"event": "speed_batch"'

# 2. Optional: inspect live Spark UI (port 4040)
kubectl -n urban-air port-forward deployment/spark-speed 4040:4040

# 3. Optional: pre-register a paired experiment run & catalog before running the experiment Job
#    (uses run.json only; never reads evaluator labels)
kubectl -n urban-air exec deployment/archiver -- sh -c \
  'python -m streaming.run_admin register-run --run-dir /path/to/paired-run --injector-version injector-v3-multisource --catalog-file /path/to/catalog.json --mapping-file /path/to/station-weather.json'

# 4. Run the speed layer for ONE experiment run (run normal and noisy sequentially; pauses live spark-speed)
#    Edit deploy/k3s/jobs/speed-experiment/kustomization.yaml: set RUN_ID, TOPICS (quality_replay_normal | quality_replay_noisy | quality_replay_raw), RULE_VERSION
deploy/k3s/scripts/run-job.sh deploy/k3s/jobs/speed-experiment

#    Or manually without run-job.sh:
kubectl -n urban-air scale deployment/spark-speed --replicas=0
kubectl -n urban-air delete job/speed-experiment --ignore-not-found
kubectl apply -k deploy/k3s/jobs/speed-experiment
kubectl -n urban-air wait --for=condition=complete job/speed-experiment --timeout=30m
kubectl -n urban-air logs job/speed-experiment
kubectl -n urban-air scale deployment/spark-speed --replicas=1
```

---

## Known limitations

1. **Untested locally:** Unit, API, manifest, and Spark tests have not been executed yet on this host (standing rule); run the VM commands above first before claiming P4 parity or crash/replay pass.
2. **No real-cluster / real-service run yet:** Nothing has run against real Kafka, MongoDB, HDFS, or two-node K3s executors.
3. **Idle dirty-key retries:** Dirty keys are retried at the start of the next micro-batch; an idle stream does not wake up on its own to retry a failed key until new Kafka input arrives.
4. **Experiment station metadata:** Stations auto-registered from experiment wrappers have `name`, `country_code`, `locality`, `timezone`, and `geo` set to `null` (snapshots carry no OpenAQ display metadata), and `station_weather` mappings require `--mapping-file` or `run_admin register-run --mapping-file`.
5. **Spark UI & monitoring metrics:** `speed_batches` captures per-batch counts, lag, source age, and dirty backlog, while live/experiment serving rows returned by `ServingResolver` still do not embed processing timestamps (`processing_lag_reason` in the API remains unchanged).
6. **Live projection vs. shared rules:** Live `EventProcessor` projections (`measurements`, `stream_rejections`) stay strict as before while hourly speed products follow shared `rules-v2` (e.g. repairing strict numeric strings), matching live batch behavior.

---

## Requests for Worker 5

1. **Confirmed compatibility with W5 handoff requests 1–4:**
   - `deploy/k3s/spark-speed.yaml` retains `STREAMING_CHECKPOINT_LOCATION` (`hdfs://hdfs-namenode:8020/urban-air/checkpoints/speed/live/live/v2`), UI port `4040`, and `app.kubernetes.io/name: spark-speed`; `streaming/speed.py` reads `STREAMING_CHECKPOINT_LOCATION` for live scope.
   - `database/speed.py` writes `speed_batches` with a BSON `ObjectId` `_id` (and unique `batch_key` string) so `check-health.sh` / `pipeline_exporter.py` can read `_id` timestamps for staleness checks.
   - `deploy/k3s/jobs/speed-experiment/` uses `kustomization.yaml` + `kind: Job` (`speed-experiment`), pod label `app.kubernetes.io/name: speed-experiment`, and mounts `spark-config` at `/etc/spark-k8s` for History Server event logs and `deploy/k3s/scripts/run-job.sh`.
2. **Optional cleanup in `deploy/k3s/jobs/batch/job.yaml`:** `streaming/quality_batch.py` `output_directory()` now accepts either a base root (`$(ARCHIVE_ROOT)/batch`) or the existing full path (`$(ARCHIVE_ROOT)/batch/$(DATASET)/$(RUN_ID)/$(RULE_VERSION)/$(GENERATION)`) without double-nesting. No manifest change is required for correctness, though simplifying `--output-path=$(ARCHIVE_ROOT)/batch` in `deploy/k3s/jobs/batch/job.yaml` is now safe if desired.
3. **Optional `deploy/k3s/config/init-schema.py` enhancement:** `streaming.speed` calls `initialize_products` and `initialize_speed` idempotently at startup, so `init-schema.py` does not strictly need changes; however, calling `database.speed.initialize_speed(db, scope)` in `init-schema.py` would pre-create `speed_batches` (and its TTL/unique indexes) before the first micro-batch runs so `check-health.sh` / `pipeline_exporter.py` sees the collection immediately after cluster init.
4. **`deploy/k3s/config/init-hdfs.sh`:** Ensure `/urban-air/checkpoints/speed/live/live` and `/urban-air/checkpoints/speed/experiment` parent directories are writable by the Spark driver user (Spark creates the leaf `v2` / `v1-<hash>` directories itself under `/urban-air/checkpoints`).

---

## Doc updates for the coordinator

Please apply the following status updates once the branches are merged and VM tests run:

- **`docs/current-state.md`**:
  - Update Capability map rows: **Live processing** (`streaming/speed.py`, `streaming/speed_core.py`, `database/speed.py`: hourly PM2.5 + weather speed products, `speed_batches` metrics), **Paired quality / Quality transport** (wrapper-v2 exact-topic allowlist `EXPERIMENT_TOPICS` resolved; `streaming/run_admin.py` + speed job write `experiment_runs` and experiment station catalog), **Serving resolver** (speed writer wired to `register_change` / `publish_speed` / `advance_frontier`; still pending real-cluster run).
  - Remove the resolved gap note about CLI topic-prefix vs. exact dispatcher mismatch.
- **`docs/course-requirements.md`**:
  - Update **Lambda architecture**, **End-to-end pipeline**, and **Streaming: State management; exactly-once** evidence columns to reference `streaming/speed.py`, `streaming/speed_core.py`, `database/speed.py`, `deploy/k3s/spark-speed.yaml`, `deploy/k3s/jobs/speed-experiment/`, and `tests/test_speed_spark.py` (keeping status `Partial` until real-cluster execution completes).
- **`docs/implementation-plan.md`**:
  - Add a P4 status note under `## P4 — Distributed speed layer and hourly products`: P4.1–P4.5 code, manifests, and tests written (see `docs/evidence/p4-speed-layer-handoff.md`); gate remains open pending VM test execution and cluster evidence.
- **`docs/README.md`**:
  - Link `docs/evidence/p4-speed-layer-handoff.md` in the evidence index.
