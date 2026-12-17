# P7 Forecasting and Noise Robustness — Worker 3 Handoff

- **Branch / Base commit:** `huyng26/p7-forecasting` on `0065e1b` (uncommitted working tree, per standing rules)
- **Scope:** P7.1–P7.6 — Spark MLlib PM2.5 forecasting, multi-join feature pipeline with saved physical plans, Spark time-series statistics, noise robustness evaluation, MongoDB forecast collections, FastAPI route wiring, and K3s ML jobs.
- **Status:** Code, manifests, owning documentation, and tests are implemented. **No unit tests, Spark jobs, or cluster workloads were executed on this machine** (per standing rule forbidding local data/Spark/unittest execution). Acceptance remains open until tests pass on the target VM/cluster and the pipeline runs on genuine multi-week P1 history.

---

## Files added and changed

### Added
- `ml/__init__.py` — package overview for the P7 forecasting modules.
- `ml/common.py` — UTC hour/timestamp helpers, code-hash versioning, Spark session wrapper, Hadoop FS text/JSON I/O (`hdfs://` and local), and local/HDFS `BatchContext` loader (`load_context`).
- `ml/features.py` — P7.1 multi-join feature pipeline (`build_features`, `write_features`), as-of weather vintage selection (`_as_of`, `available_at <= origin`), explicit `SortMergeJoin` + `BroadcastHashJoin` strategies with before/after `plans.txt`, partition-pruned product reads (`read_products`), Spark time-series statistics (`time_series_statistics` -> `stats.json`), and date-partitioned Parquet output with `manifest.json`.
- `ml/train.py` — P7.2/P7.3 chronological splits with ≥24 h purge gap (`make_split`), train-only column selection (`choose_columns`), MLlib `Pipeline` (`SQLTransformer` missingness indicators → median `Imputer` → `StringIndexer` + `OneHotEncoder` → `VectorAssembler` → pooled `GBTRegressor`), optional bounded chronological grid search (`--tune`), persistence comparison (`evaluate`), validation promotion gate (`promotion_decision`), immutable model artifacts (`pipeline/`, `model_card.json`, `metrics.json`, `split.json`), and MongoDB model registration (`register`).
- `ml/robustness.py` — P7.4 fixed-model noise robustness evaluation (`cohort`, `evaluate_conditions`, `run`) comparing `normal`, `noisy_untreated` (where representable), and `noisy_preprocessed` features against untouched normal-reference test targets with full-cohort coverage, `inference_failures`, common-cohort metrics, and `robustness.json`.
- `ml/predict.py` — P7.5 single-origin (default: latest complete hour) 1–24 h inference (`forecast_rows`, `publish`) reusing `ml.features.build_features`, serving either the promoted model or the labeled `persistence:<model_id>` baseline, with explicit `ok` / `degraded` / `unavailable` quality statuses.
- `database/forecasts.py` — scope-guarded MongoDB `models` and `predictions` collections (`FORECAST_SCHEMA_VERSION = 1`), strict `$jsonSchema` validators, unique indexes, idempotent model registration/activation, canonical-origin prediction keying, and chunked upserts.
- `deploy/k3s/jobs/ml/kustomization.yaml` — top-level ML kustomization (`params` + sequential `ml-pipeline` Job + suspended `ml-predict-hourly` CronJob) compatible with `deploy/k3s/scripts/run-job.sh ml --pause-speed`.
- `deploy/k3s/jobs/ml/params/kustomization.yaml` — shared `ml-params` ConfigMap (`FEATURE_VERSION`, `MODEL_ID`, `GENERATION`, split dates, HDFS roots under `hdfs://hdfs-namenode:8020/urban-air/{features,models}`).
- `deploy/k3s/jobs/ml/job-pipeline.yaml` — sequential `ml-pipeline` Job (`initContainers`: `ml-features` → `ml-train`, main container: `ml-predict`) so stages never race and never exceed 2 executors concurrently.
- `deploy/k3s/jobs/ml/cronjob-predict.yaml` — optional `ml-predict-hourly` CronJob (`suspend: true`, `concurrencyPolicy: Forbid`).
- `deploy/k3s/jobs/ml/features/{kustomization.yaml,job.yaml}` — standalone `ml-features` Job (no MongoDB secret mounted).
- `deploy/k3s/jobs/ml/train/{kustomization.yaml,job.yaml}` — standalone `ml-train` Job.
- `deploy/k3s/jobs/ml/predict/{kustomization.yaml,job.yaml}` — standalone `ml-predict` Job.
- `tests/ml_support.py` — deterministic synthetic hourly PM2.5 + weather generator (clearly marked `SYNTHETIC = True`) and plain-Python model/prediction fixtures.
- `tests/test_ml_features.py` — Spark tests for window lags/rolling stats vs hand computation, missing-hour non-shift, cyclic/circular encodings, PM2.5/weather leakage tests, `SortMergeJoin`/`BroadcastHashJoin` physical plan assertions, partition pruning, Spark statistics, and feature manifest/immutability.
- `tests/test_ml_train.py` — Spark + policy tests for ≥24 h split gaps, promotion gate, hand-computed persistence/model metrics, train-only transform non-leakage when test split is perturbed, pipeline fit/predict round trip, unseen-station handling, `unavailable` prediction rows, MongoDB validator compliance, and noise robustness coverage/common-cohort accounting.
- `tests/test_forecasts_store.py` — `database/forecasts.py` and `MongoRepository` forecast/metrics tests on `FakeDatabase`.
- `tests/test_forecast_api.py` — FastAPI route tests for `/api/v1/forecasts` and `/api/v1/models/{model_id}/metrics` (including demo unavailability, promoted model, labeled persistence baseline, unavailable prediction rows, and scope isolation).
- `tests/test_jobs_ml.py` — static text and PyYAML manifest checks for `deploy/k3s/jobs/ml/`.
- `docs/evidence/p7-forecasting-handoff.md` — this handoff document.

### Modified
- `ml/quality_features.py` — replaced placeholder with Spark `rangeBetween` past-only PM2.5 lag, rolling mean/std, coverage, source-age, and flag/warning window features (`history_features`).
- `pyproject.toml` — added `ml` optional dependency extra (`pyspark==3.5.8`, `numpy==1.26.4`, `pandas==2.2.3`, `pyarrow==17.0.0`, `pymongo>=4.10,<5`) and added `"ml*"` to `[tool.setuptools.packages.find] include`.
- `api/main.py` — wired `/api/v1/forecasts` and `/api/v1/models/{model_id}/metrics` to `repo.forecasts(...)` and `repo.model_metrics(..., split="test")`; response schemas in `api/schemas.py` and API fixtures remain unchanged.
- `api/repository.py` — cleanly scoped forecast/model-metrics additions (`NO_FORECAST`, `NO_PREDICTIONS`, `FORECAST_STATUS`, `forecast_view`, `serving_note`, `metrics_result`, `ProductRepository` protocol methods, and `MongoRepository.forecasts` / `MongoRepository.model_metrics`).
- `api/demo.py` — added `predictions`/`models` fields to `Scope` (empty in demo so demo still returns honest `unavailable`) and `MemoryRepository.forecasts` / `MemoryRepository.model_metrics`.
- `docs/forecasting.md` — updated from target specification to reflect implemented P7 modules, schemas, CLI/K8s commands, and acceptance tests while keeping the P7 gate explicitly open pending genuine P1 history.

---

## Course requirements coverage (`docs/course-requirements.md`)

| Course requirement row | Code location | Cluster run evidence & what to quote in the report |
| --- | --- | --- |
| **Window functions (rolling features)** | `ml/quality_features.py` (`history_features`, `Window.partitionBy("station_id").orderBy("hour_epoch").rangeBetween(...)`) | `<features>/<fv>/manifest.json` + `<features>/<fv>/plans.txt` (`Window` operators over epoch seconds for lags 1/3/6/12/24/48 h and rolling 3/6/24 h mean/std/coverage without lag-shifting across gaps). |
| **Broadcast join (dimensions)** | `ml/features.py` (`dimensions`, `_stage` using `F.broadcast(dim)` for `dims.mapping` and `dims.catalog`) | `<features>/<fv>/plans.txt` (`features_after` shows exactly 2 `BroadcastHashJoin` / `BroadcastExchange` nodes for station-weather mapping and coverage catalog). |
| **Sort-merge join** | `ml/features.py` (`build_features` using `.hint("merge")` for PM2.5 × `now` weather, × `target_wx` weather, and × `labels`, with `autoBroadcastJoinThreshold=-1` and `adaptive.enabled=false`) | `<features>/<fv>/plans.txt` (`features_after` shows 3 `SortMergeJoin` nodes for large × large fact joins). |
| **Multiple-join optimization** | `ml/features.py` (`build_features(..., optimised=False)` vs `optimised=True`, `_date_bounds`, `_weather_side`, `_slim_sql`, `plans_text`) | `<features>/<fv>/plans.txt` compares `features_before` (5 `SortMergeJoin`s, unpruned/unslimmed weather vintage arrays) against `features_after` (`PartitionFilters`, pre-shuffle vintage slimming, 2 `BroadcastHashJoin`s + 3 `SortMergeJoin`s) with identical output rows; quote Spark UI stage shuffle read/write bytes from Spark History Server. |
| **Machine learning (MLlib)** | `ml/train.py` (`build_pipeline`, `fit_model`, `train_model`, `evaluate`, `promotion_decision`), `ml/predict.py` (`forecast_rows`), `ml/robustness.py` (`run`) | `<models>/<model_id>/model_card.json`, `metrics.json`, `split.json`, `robustness.json`, and `pipeline/` metadata on HDFS plus MongoDB `models` / `predictions` documents and `/api/v1/forecasts` + `/api/v1/models/<id>/metrics` responses. **Real accuracy requires genuine multi-week P1 history — never quote synthetic metrics as results.** |
| **Statistical computations / time series** | `ml/features.py` (`time_series_statistics`: per-station `F.corr` vs weather variables, lag-1/lag-24 autocorrelation via `rangeBetween` + `F.corr`, `F.percentile_approx`, pooled `approxQuantile`) | `<features>/<fv>/stats.json` (per-station distributions, quantiles, lag-1/lag-24 autocorrelations with pair counts, and PM2.5-vs-weather Pearson correlations). |

---

## Verification run on this machine (static checks only)

Per standing rule #1 (**NO LOCAL DATA/TEST EXECUTION**), no `unittest`, PySpark, Docker, or data generation commands were executed on this machine.

Static checks executed:
1. `python3 -m py_compile` on every created/modified Python file (`database/forecasts.py`, `ml/__init__.py`, `ml/common.py`, `ml/features.py`, `ml/quality_features.py`, `ml/train.py`, `ml/predict.py`, `ml/robustness.py`, `api/demo.py`, `api/main.py`, `api/repository.py`, `tests/ml_support.py`, `tests/test_forecast_api.py`, `tests/test_forecasts_store.py`, `tests/test_ml_features.py`, `tests/test_ml_train.py`, `tests/test_jobs_ml.py`): **PASSED (exit 0)**.
2. Static YAML and Kustomize inspection of all 10 files under `deploy/k3s/jobs/ml/` against `tests/test_deploy.py` and `tests/test_jobs_ml.py`: verified unique workload names, `namespace: urban-air`, no `..` Kustomize traversals, pinned `urban-air-quality-spark-k8s:local` with `imagePullPolicy: Never`, `spark-driver` SA, `enableServiceLinks: false`, `allowPrivilegeEscalation: false`, driver envelope (`300m` CPU / `1Gi` req / `1536Mi` limit), `spark-config` mount, least-privilege secrets (`ml-features` mounts no Mongo secret), and `suspend: true` on `ml-predict-hourly`.
3. `git log --oneline -1`: verified HEAD unchanged at `0065e1b`.

### Tests NOT RUN locally — exact commands for Node A / Azure VM

Run from the repository root after merging/pulling onto Node A (or a machine with the `urban-air-quality-spark-k8s:local` / `urban-air-quality-spark-test:local` image):

```sh
# 1. Pure-Python / no-extras baseline (skips Spark/API/PyYAML tests cleanly):
python3 -m unittest discover -s tests -v

# 2. Forecast storage, API, manifest, and deploy tests (inside spark-test or Python env with api,deploy,ml extras):
python3 -m unittest \
  tests.test_forecasts_store \
  tests.test_forecast_api \
  tests.test_api_core \
  tests.test_api_routes \
  tests.test_jobs_ml \
  tests.test_deploy -v

# 3. Spark ML feature, training, inference, and robustness tests (inside spark-test / spark-k8s container):
docker run --rm --memory 1800m -v "$PWD":/src:ro -w /src -e PYTHONPATH=/src:/src/tests \
  urban-air-quality-spark-k8s:local \
  python -m unittest tests.test_ml_features tests.test_ml_train -v

# 4. Validate Kustomize rendering on Node A (with kubectl installed):
kubectl kustomize deploy/k3s/jobs/ml > /dev/null
kubectl kustomize deploy/k3s/jobs/ml/params > /dev/null
kubectl kustomize deploy/k3s/jobs/ml/features > /dev/null
kubectl kustomize deploy/k3s/jobs/ml/train > /dev/null
kubectl kustomize deploy/k3s/jobs/ml/predict > /dev/null
```

---

## Cluster execution commands (K3s)

Prerequisite: a completed batch generation on HDFS (`<ARCHIVE_ROOT>/batch/<DATASET>/<RUN_ID>/<RULE_VERSION>/<GENERATION>/{pm25_hourly,weather}`) and frozen context JSON uploaded to HDFS (e.g., `hdfs://hdfs-namenode:8020/urban-air/context/station-weather.json` and optionally `catalog.json`).

### 1. Edit parameters once
Edit `deploy/k3s/jobs/ml/params/kustomization.yaml` (`GENERATION`, `FEATURE_VERSION`, `MODEL_ID`, `ORIGINS`, optional `VALIDATION_START` / `TEST_START`, `MAPPING_FILE`, `CATALOG_FILE`).

### 2. Run the full sequential ML pipeline (`ml-features` → `ml-train` → `ml-predict`)
Uses Worker 5's `run-job.sh` (pauses `spark-speed`, runs `ml-pipeline` with 2 executors one stage at a time, resumes `spark-speed`, installs the suspended `ml-predict-hourly` CronJob):

```sh
deploy/k3s/scripts/run-job.sh ml --pause-speed
```

Or with raw `kubectl`:

```sh
kubectl -n urban-air scale deployment/spark-speed --replicas=0
kubectl -n urban-air delete job ml-pipeline --ignore-not-found
kubectl apply -k deploy/k3s/jobs/ml
kubectl -n urban-air wait --for=condition=complete job/ml-pipeline --timeout=60m
kubectl -n urban-air logs job/ml-pipeline -c ml-features
kubectl -n urban-air logs job/ml-pipeline -c ml-train
kubectl -n urban-air logs job/ml-pipeline -c ml-predict
kubectl -n urban-air scale deployment/spark-speed --replicas=1
```

### 3. Run individual stages independently

```sh
kubectl apply -k deploy/k3s/jobs/ml/params
deploy/k3s/scripts/run-job.sh ml/features --pause-speed
deploy/k3s/scripts/run-job.sh ml/train --pause-speed
deploy/k3s/scripts/run-job.sh ml/predict --pause-speed
```

### 4. Inspect saved evidence on HDFS and via API

```sh
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -ls /urban-air/features/fv-v1 /urban-air/models/gbt-v1
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -cat /urban-air/features/fv-v1/plans.txt
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -cat /urban-air/features/fv-v1/stats.json
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -cat /urban-air/models/gbt-v1/model_card.json
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -cat /urban-air/models/gbt-v1/metrics.json
```

### 5. Run noise robustness evaluation (P7.4)
After building `normal`, `noisy_preprocessed`, and (where representable) `noisy_untreated` feature versions with `--targets-products` pointing at the normal batch generation:

```sh
kubectl -n urban-air run ml-robustness --rm -it --restart=Never \
  --image=urban-air-quality-spark-k8s:local --image-pull-policy=Never \
  --overrides='{"spec":{"serviceAccountName":"spark-driver"}}' -- \
  python -m ml.robustness \
    --model hdfs://hdfs-namenode:8020/urban-air/models/gbt-v1 \
    --reference hdfs://hdfs-namenode:8020/urban-air/features/fv-normal \
    --condition normal=hdfs://hdfs-namenode:8020/urban-air/features/fv-normal \
    --condition noisy_preprocessed=hdfs://hdfs-namenode:8020/urban-air/features/fv-noisy-prep \
    --condition noisy_untreated=hdfs://hdfs-namenode:8020/urban-air/features/fv-noisy-untreated
```

### 6. Optional hourly inference CronJob (suspended by default)

```sh
# Enable only when spark-speed is scaled down or node headroom is confirmed:
kubectl -n urban-air patch cronjob ml-predict-hourly -p '{"spec":{"suspend":false}}'
# Suspend again before ending a session:
kubectl -n urban-air patch cronjob ml-predict-hourly -p '{"spec":{"suspend":true}}'
```

---

## Known limitations

1. **No real-data evaluation yet:** P7 requires genuine multi-week P1 history across stations. Synthetic tests prove mechanics (leakage prevention, split gaps, physical join plans, metric arithmetic, storage/API round trip) and must never be reported as predictive accuracy.
2. **Retrospective weather caveat:** Historical weather collected during dataset construction is retrospective unless authentic archived forecast vintages establish `available_at <= origin`; target-hour weather features are null when no causal forecast vintage exists.
3. **Point predictions only:** Predictions are non-negative point estimates without uncertainty intervals.
4. **Tests unexecuted locally:** All new/modified tests were statically verified with `py_compile` and manual review only; execute them on Node A / Azure VM before merging or reporting pass counts.
5. **Dashboard forecast view:** API schemas (`api/schemas.py`) were kept unchanged, so existing dashboard forecast wiring requires no breaking API change; rendering per-horizon persistence vs model metrics charts and robustness tables in the React dashboard remains a follow-up if desired.
6. **Batch Job output path check:** `ml-params` reads `--products=$(ARCHIVE_ROOT)/batch/$(DATASET)/$(RUN_ID)/$(RULE_VERSION)/$(GENERATION)`, matching `streaming/quality_batch.py`'s `output_directory()` layout (`<output-path>/<scope>/<run_id>/<rule_version>/<generation>/`). See Request #2 for Worker 5 below.

---

## Requests for Worker 5

1. **HDFS directories (`deploy/k3s/config/init-hdfs.sh`):** Ensure `/urban-air/features`, `/urban-air/models`, and `/urban-air/context` (for frozen `station-weather.json` and `catalog.json`) are created idempotently by `init-hdfs`.
2. **Check `deploy/k3s/jobs/batch/job.yaml` line 48 (`--output-path`):** Currently `deploy/k3s/jobs/batch/job.yaml` passes `--output-path=$(ARCHIVE_ROOT)/batch/$(DATASET)/$(RUN_ID)/$(RULE_VERSION)/$(GENERATION)`, while `streaming/quality_batch.py` (`output_directory`) appends `<scope>/<run_id>/<rule_version>/<generation>` to `--output-path`. Changing `batch/job.yaml` line 48 to `--output-path=$(ARCHIVE_ROOT)/batch` prevents double-nesting and aligns directly with `ml-params`'s `--products=$(ARCHIVE_ROOT)/batch/$(DATASET)/$(RUN_ID)/$(RULE_VERSION)/$(GENERATION)`.
3. **Spark image (`deploy/docker/Dockerfile.spark-k8s` / `Dockerfile.spark`):** Ensure `ml/` is copied into the image and the `ml` extra dependencies (`pyspark==3.5.8`, `numpy==1.26.4`, `pandas==2.2.3`, `pyarrow==17.0.0`, `pymongo>=4.10,<5`) are installed so `python -m ml.{features,train,predict,robustness}` works on driver and executors.
4. **Optional schema init (`deploy/k3s/config/init-schema.py`):** `ml.train` and `ml.predict` call `database.forecasts.initialize_forecasts(db, scope)` idempotently on first write, so `init-schema.py` is not blocked; optionally calling `initialize_forecasts` there ensures `models` and `predictions` validators/indexes exist immediately after `init-schema`.
5. **Merge coordination on `api/repository.py`:** Worker 3's edits are cleanly isolated to forecast constants (`NO_FORECAST`, `NO_PREDICTIONS`, `FORECAST_STATUS`), helper functions (`forecast_view`, `serving_note`, `metrics_result`), and `forecasts`/`model_metrics` methods on `ProductRepository` and `MongoRepository`.

---

## Doc updates for the coordinator

Do not edit these files from Worker 3; apply on merge:

- **`docs/current-state.md`:** Add `ml/` (`features.py`, `quality_features.py`, `train.py`, `predict.py`, `robustness.py`, `common.py`), `database/forecasts.py`, `deploy/k3s/jobs/ml/`, and wired `/api/v1/forecasts` + `/api/v1/models/{model_id}/metrics` routes; note P7 code is implemented and awaiting VM test execution + genuine P1 history run.
- **`docs/course-requirements.md`:** Update the six P7 rows in the Spark skills table — Window functions (rolling features), Broadcast join (dimensions), Sort-merge join, Multiple-join optimization, Machine learning (MLlib), and Statistics/time series — to **Done (code written; awaiting VM tests and real-data cluster evidence)**, pointing to `ml/quality_features.py`, `ml/features.py`, `ml/train.py`, `ml/predict.py`, `ml/robustness.py`, and `deploy/k3s/jobs/ml/`.
- **`docs/implementation-plan.md`:** Add an implementation progress note under **P7 — Forecasting and noise robustness** linking to `docs/evidence/p7-forecasting-handoff.md`, noting P7.1–P7.6 code/manifests/tests exist while the P7 gate remains open pending VM test runs and genuine P1 history.
- **`docs/data-contracts.md`:** Move `models` and `predictions` from "Target product collections" to implemented (`database/forecasts.py`, `FORECAST_SCHEMA_VERSION = 1`).
- **`docs/README.md`:** Link `docs/evidence/p7-forecasting-handoff.md` in the evidence list if evidence handoffs are indexed there.
