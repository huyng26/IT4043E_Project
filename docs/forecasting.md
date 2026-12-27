# PM2.5 forecasting and robustness

**Status: P7.1–P7.6 code, MongoDB storage, API routes, Kubernetes jobs and tests are implemented** (in `ml/`, `database/forecasts.py`, `api/`, and `deploy/k3s/jobs/ml/`). **The P7 acceptance gate remains open** until the pipeline runs on genuine multi-week P1 history on the Kubernetes cluster and the test suite is executed on the target VM environment. Never present synthetic test numbers as forecast results. Graph analysis is separate optional P9 work.

## Implemented modules

| Module | Role | Outputs |
| --- | --- | --- |
| [`ml/quality_features.py`](../ml/quality_features.py) | Past-only PM2.5 window features (`rangeBetween` on epoch seconds): lags 1/3/6/12/24/48 h, rolling mean/std/coverage 3/6/24 h, last-missing flag, source age, 24 h flag/warning counts | Used by `ml.features` |
| [`ml/features.py`](../ml/features.py) | Multi-join feature pipeline (`SortMergeJoin` for PM2.5 × weather × labels, `BroadcastHashJoin` for station-weather mapping and catalog), as-of weather vintage selection (`available_at <= origin`), cyclic time and circular wind encodings, Spark time-series statistics | `<features>/<feature_version>/{features/date=*/,manifest.json,stats.json,plans.txt}` |
| [`ml/train.py`](../ml/train.py) | Chronological split with ≥24 h purge gaps, persistence baseline, pooled `GBTRegressor` MLlib `Pipeline` (`SQLTransformer` missingness indicators → train-only median `Imputer` → `StringIndexer`/`OneHotEncoder` with unseen-station bucket → `VectorAssembler` → `GBTRegressor`), bounded chronological tuning (`--tune`), validation promotion gate, MongoDB registration | `<models>/<model_id>/{pipeline/,model_card.json,metrics.json,split.json}` + MongoDB `models` |
| [`ml/robustness.py`](../ml/robustness.py) | Fixed-model evaluation on normal, noisy-untreated (where representable) and noisy-preprocessed feature sets against untouched normal-reference test targets; common-cohort and full-cohort coverage accounting | `<models>/<model_id>/robustness.json` |
| [`ml/predict.py`](../ml/predict.py) | One-origin (default: latest complete hour) 1–24 h inference using `ml.features.build_features`, policy-aware serving (promoted model or labeled `persistence:<model_id>` baseline), explicit `unavailable` / `degraded` quality statuses | MongoDB `predictions` (+ optional JSON) |
| [`ml/compare.py`](../ml/compare.py) | Scores a new model and the served one on the new model's validation hours (each as it serves, common cohort with persistence) and activates the lower error; ties go to the new model | MongoDB `models.serving` |
| [`ml/retrain.py`](../ml/retrain.py) | Nightly run: pause `spark-speed` → batch recount → features → train (`--no-activate`) → compare → predict → resume `spark-speed`, always | New generation, features, model, predictions |
| [`ml/common.py`](../ml/common.py) | UTC hour/timestamp helpers, code-hash versioning, Spark session and Hadoop FS JSON/text I/O (`hdfs://` and local paths), local/HDFS `BatchContext` loader | Shared across `ml/` |
| [`database/forecasts.py`](../database/forecasts.py) | Scope-guarded MongoDB `models` and `predictions` collections (`FORECAST_SCHEMA_VERSION = 1`), strict JSON Schema validators, unique indexes, idempotent registration/activation and bulk upserts | Live `urban_air_quality` or experiment `urban_air_quality_quality` |
| [`api/main.py`](../api/main.py), [`api/repository.py`](../api/repository.py), [`api/demo.py`](../api/demo.py) | Wired `/api/v1/forecasts` and `/api/v1/models/{model_id}/metrics` to `database/forecasts.py` (and demo `MemoryRepository`); honest `unavailable` status with reason when no model or predictions exist; response schemas in `api/schemas.py` unchanged | Served via FastAPI |
| [`deploy/k3s/jobs/ml/`](../deploy/k3s/jobs/ml/) | Shared `ml-params` ConfigMap, sequential `ml-pipeline` Job (`ml-features` → `ml-train` → `ml-predict`), standalone stage Jobs (`features/`, `train/`, `predict/`), suspended `ml-predict-hourly` CronJob (`suspend: true`), and the nightly `ml-retrain` CronJob with its `ml-retrain` service account | Applied on K3s |

Dependencies live in the optional `ml` extra in [`pyproject.toml`](../pyproject.toml) (`pyspark==3.5.8`, `numpy==1.26.4`, `pandas==2.2.3`, `pyarrow==17.0.0`, `pymongo>=4.10,<5`).

## Prediction task

Predict station/hour PM2.5 at horizons 1–24 hours from a declared whole-hour UTC forecast origin `O`.
The baseline is persistence (`pm25_lag_1`: the last complete hour `[O - 1 h, O)`). The learned model is one pooled Spark MLlib `GBTRegressor` with `horizon` (1–24) as an input feature; each eligible origin is expanded into 24 direct horizon examples with no recursive prediction feeding. Separate per-horizon models remain a later experiment.

Training requires enough genuine usable history across the selected stations (`--min-span-hours`, default 168 h / 7 days minimum for split feasibility; real accuracy requires multi-week genuine P1 history). If the timeline cannot support train/validation/test splits with ≥24 h purge gaps, `ml.train` exits with status `4` (`InsufficientHistory`) rather than fabricating an evaluation. Synthetic data is never training/evaluation history.

## Target and feature contracts

Targets are untouched, usable normal-reference PM2.5 station/hour values for the hour starting at `O + (h - 1)` and ending at `valid_time = O + h`. Corrupted labels are never used for training or scoring; for noisy feature builds, pass `--targets-products` pointing at the normal-run batch generation directory. Target labels are never imputed (`target_available = false` when missing).

Implemented feature groups (`ml.features.NUMERIC_FEATURES` + encoded `station_id`):

| Group | Implemented columns | Availability rule |
| --- | --- | --- |
| PM2.5 history | `pm25_lag_{1,3,6,12,24,48}`, `pm25_{mean,std}_{3,6,24}h` | `rangeBetween` on epoch seconds ending at `O - 1 h` (never `lag()`, so gaps do not shift lags) |
| Time | `horizon`, `origin_hour_{sin,cos}`, `origin_dow_{sin,cos}`, `target_hour_{sin,cos}` | Deterministic from UTC origin and target hour |
| Weather (last hour & target hour) | `wx_{now,tgt}_{temperature_2m,relative_humidity_2m,surface_pressure,wind_speed_10m,precipitation}`, `wx_{now,tgt}_wind_dir_{sin,cos}`, `wx_{now,tgt}_age_hours` | As-of filter over newest-first vintages: only `available_at <= origin` |
| Quality | `pm25_cov_{3,6,24}h`, `pm25_last_missing`, `pm25_age_hours`, `pm25_flagged_24h`, `pm25_warned_24h`, `pm25_last_coverage` | Computed from the same past-only PM2.5 product inputs |
| Station | `catalog_hourly_sensors` + `StringIndexer(handleInvalid="keep")` + `OneHotEncoder(dropLast=False)` | Mapping/catalog known for the snapshot; unseen stations share one extra bucket |

### Multi-join pipeline and physical plan evidence

`ml.features.build_features` executes five joins under fixed planner settings (`autoBroadcastJoinThreshold=-1`, `adaptive.enabled=false`) so the executed plan matches the declared strategy:

1. PM2.5 history windows (`history_features`) over `pm25_hourly` unioned with the origin grid placeholders.
2. `BroadcastHashJoin` with frozen station-weather mapping (`dims.mapping`) and coverage catalog (`dims.catalog`).
3. `SortMergeJoin` (`.hint("merge")`) with weather history at `last_epoch = origin - 1 h`, followed by as-of vintage selection (`wx_now_*`).
4. Horizon expansion (`1..24`) and `SortMergeJoin` with weather history at `target_epoch = origin + (h - 1) h` (`wx_tgt_*`, same `available_at <= origin` cutoff).
5. `SortMergeJoin` with reference labels (`pm25_hourly` at `target_epoch`).

`ml.features.write_features` saves `explain("formatted")` for both `optimised=False` (no early filters, no vintage slimming before shuffle, no broadcast hints: 5 `SortMergeJoin`s) and `optimised=True` (partition pruning, early time filter, pre-shuffle vintage slimming, broadcast dimensions: 2 `BroadcastHashJoin`s + 3 `SortMergeJoin`s) into `<features>/<feature_version>/plans.txt`.

### Time-series statistics

`ml.features.time_series_statistics` computes and writes `<features>/<feature_version>/stats.json`:

- Per-station non-null count, mean, sample standard deviation, min, max, and `percentile_approx` quantiles (`0.05, 0.25, 0.5, 0.75, 0.95, 0.99`).
- Per-station autocorrelation (`F.corr`) at lags 1 h and 24 h (with exact pair counts).
- Per-station Pearson correlation (`F.corr`) between PM2.5 (`pm25_lag_1`) and each available weather variable (`wx_now_*`, including circular wind components) with pair counts.
- Pooled `approxQuantile` distribution across all stations.

## Weather availability and historical limitations

A weather vintage with `available_at > origin` is excluded by `_as_of` even if its `valid_time <= origin`. `issue_time=null` never substitutes `valid_time` as availability. When no vintage has `available_at <= origin`, weather features and age remain null (and are imputed with training medians plus missingness indicators).

Historical weather fetched during dataset construction is retrospective unless authentic archived forecast vintages establish earlier availability. Report retrospective experiments separately; never fabricate vintages.

## Chronological split

`ml.train.make_split` freezes calendar boundaries before fitting:

- Explicit `--validation-start` and `--test-start` freeze boundaries directly; otherwise the earliest 60% of the labelled origin timeline is training, the next 20% validation, and the final 20% test.
- One shared UTC boundary applies across all stations; rows are never split randomly.
- Training origins end `gap_hours` (≥24) before `validation_start`, and validation origins end `gap_hours` before `test_start`, so no 24-hour label overlaps the next split.
- Historical lag windows may reach into earlier periods because those observations were available at the origin.
- Column selection (`choose_columns`), median `Imputer`, `StringIndexer`/`OneHotEncoder`, and optional `--tune` hyperparameter search (bounded 4-point grid: depth 3/5 × iterations 20/`--max-iter`) fit on training/validation only. The held-out test split is evaluated once after promotion is decided.

## Missingness

Observation products are never interpolated. In the training pipeline:

- Columns that are entirely null in training are dropped and recorded in `model_card.json`.
- Remaining nullable inputs receive binary missingness indicators (`SQLTransformer`, for columns with training nulls) and median imputation (`Imputer`, fitted on training only).
- Raw GBT predictions are clipped at `0.0` (`non_negative`, preserving nulls).
- Target labels are never imputed; excluded unlabelled rows per split are counted in `split.json` and `model_card.json`.
- At inference (`ml.predict`), stations with zero usable PM2.5 coverage in the last 24 h (or missing `pm25_lag_1` under persistence serving) emit explicit `quality_status = "unavailable"` rows with `prediction_ug_m3 = null`. Stations with missing lag-1 or 24 h coverage below `0.5` emit `quality_status = "degraded"` (mapped to API status `stale`).

## Noise robustness protocol (P7.4)

`ml.robustness` evaluates one fixed normal-trained `PipelineModel` against the same untouched normal-reference test targets across declared conditions (`normal`, `noisy_untreated` where representable, `noisy_preprocessed`):

- Every condition's features are built with `ml.features --targets-products <normal-generation>` so labels stay identical.
- Any reference test key missing from a condition—or whose `pm25_cov_24h` is `0` / null—is counted as an `inference_failure` rather than dropped silently.
- `robustness.json` reports full-cohort `coverage_of_reference_cohort`, `inference_failures`, `own_cohort` metrics, `common_cohort` metrics (intersection of all evaluated conditions) side by side with persistence, per-horizon breakdowns, and `not_evaluated` for any omitted condition.

## Metrics, storage, API and publication

- `ml.train` writes `<models>/<model_id>/{pipeline/,model_card.json,metrics.json,split.json}` with per-horizon and micro/macro-station MAE, RMSE, target counts, persistence coverage, and common-cohort comparisons.
- **Promotion gate (`promotion_decision`)**: promote the learned model only if on validation (common cohort with persistence) it beats persistence MAE on at least `--promotion-share` (default 75%) of evaluable horizons (≥20 common targets each, ≥12 evaluable horizons) AND has a lower overall validation MAE. Otherwise `serving_policy = "persistence"`, and predictions are published under the explicit label `persistence:<model_id>`.
- **MongoDB (`database/forecasts.py`)**: `models` (immutable card, metrics, artifact path, `promoted`, `serving_policy`, `serving` flag) and `predictions` (unique on `(scope, run_id, station_id, origin, horizon_hours, model_id)` with `prediction_ug_m3`, `valid_time`, `input_cutoff`, `produced_at`, `quality_status`, `feature_version`, `content_sha256`), isolated between live and experiment databases.
- **API**: `/api/v1/forecasts` serves the active model's (or requested model's) latest-origin 1–24 h rows with `status` (`ready` / `stale` / `unavailable`) and synthetic/baseline notes in `meta.reason`. `/api/v1/models/{model_id}/metrics` serves held-out `test` metrics for `<model_id>` or `persistence:<model_id>`, and returns `unavailable` when no model is registered. No uncertainty band is claimed.
- **Dashboard**: the [Forecast tab](api-dashboard.md#forecast-view) shows the
  input cutoff and all 24 horizons. The model's common-cohort errors
  (`model_common_mae`, `model_common_rmse`) and persistence errors keep their
  separate sample counts. A paired MAE bar requires a positive `common_n`
  equal to `persistence_n`.

## CLI and Kubernetes commands

Local / Spark container execution:

```sh
python -m ml.features --products <batch-gen-dir> --mapping-file <mapping.json> \
  [--catalog-file <catalog.json>] --output <features-root>/<feature-version> \
  --origins 2026-03-01T00:00Z/2026-03-31T00:00Z

python -m ml.train --features <features-root>/<feature-version> \
  --models <models-root> --model-id <model-id> \
  [--validation-start ISO --test-start ISO] [--tune] \
  --database urban_air_quality --scope live --run-id live

python -m ml.predict --products <batch-gen-dir> --mapping-file <mapping.json> \
  --model-path <models-root>/<model-id> --origin latest \
  --database urban_air_quality --scope live --run-id live

python -m ml.robustness --model <models-root>/<model-id> \
  --reference <features-root>/<normal-fv> \
  --condition normal=<features-root>/<normal-fv> \
  --condition noisy_untreated=<features-root>/<untreated-fv> \
  --condition noisy_preprocessed=<features-root>/<preprocessed-fv>
```

Cluster execution on K3s (edit [`deploy/k3s/jobs/ml/params/kustomization.yaml`](../deploy/k3s/jobs/ml/params/kustomization.yaml) first; pause `spark-speed` so only one two-executor workload runs at a time):

```sh
# Full sequential pipeline (features -> train -> predict) + suspended hourly CronJob:
deploy/k3s/scripts/run-job.sh ml --pause-speed

# PM25_SOURCE picks one series type (or `fused`); only stations in MAPPING_FILE are used,
# and ml.predict reuses the source recorded in the model card.
# Or individual stages:
kubectl apply -k deploy/k3s/jobs/ml/params
deploy/k3s/scripts/run-job.sh ml/features --pause-speed
deploy/k3s/scripts/run-job.sh ml/train --pause-speed
deploy/k3s/scripts/run-job.sh ml/predict --pause-speed
```

## Scheduled retraining

`ml-retrain` ([`cronjob-retrain.yaml`](../deploy/k3s/jobs/ml/cronjob-retrain.yaml)) runs
`ml.retrain` every day at 19:00 UTC (02:00 in Vietnam and Thailand). Each run takes about
30-40 minutes:

1. Scale `spark-speed` to 0 and wait until no Spark pod runs. On the single 4-vCPU node a
   Spark application (driver and one executor) reserves about 1.3 vCPU, so the speed job
   and a batch job do not fit together (measured 24 December: 94% of allocatable CPU
   reserved during a recount with the speed job off). Records wait in Kafka (7-day
   retention); the speed job continues from its checkpoint, nothing is skipped.
2. Batch recount of the whole archive into a new generation `live-<YYYYMMDD-HHMM>`.
3. Features `fv-<generation>` with origins from the start of `ORIGINS` to the current hour,
   and model `gbt-<generation>`, trained with `--no-activate`.
4. `ml.compare` activates the new model only if its error on the new validation hours is
   not higher than the served model's.
5. `ml.predict` from the served model and the new generation: 24 hourly forecasts per
   station, so a daily run keeps the Forecast page filled.
6. Scale `spark-speed` back, also after a failed step or the 2.5 h deadline (SIGTERM). The
   previous count is stored in the `urban-air/retrain-paused-replicas` annotation while
   paused, so a run that was killed outright is repaired by the next one. A speed job
   that was already at 0 stays at 0.

Too little history (`ml.train` exit 4) or a failed training keeps the served model and
still renews its forecasts. The pod requests 100m CPU (not 300m) so it fits next to the
running speed job it has to pause. `ml-retrain` may only `get` and `patch` the
`spark-speed` Deployment, plus the `spark-driver` rights.

```sh
kubectl apply -k deploy/k3s/jobs/ml                                        # install
kubectl -n urban-air create job --from=cronjob/ml-retrain ml-retrain-manual # run now
kubectl -n urban-air logs -f job/ml-retrain-manual | grep '"event"'         # follow
kubectl -n urban-air patch cronjob ml-retrain -p '{"spec":{"suspend":true}}' # stop
```

If the VM is off at 19:00 UTC, the run is skipped (`startingDeadlineSeconds: 3600`);
start one by hand. Every run keeps its generation (about 0.6 GB in HDFS) and its views in
MongoDB; old generations are not deleted automatically yet.

`ml-predict-hourly` stays suspended: it reads one fixed generation, so it would repeat the
same origin every hour.

## Acceptance tests

Covered by `tests/test_ml_features.py`, `tests/test_ml_train.py`, `tests/test_forecasts_store.py`, `tests/test_forecast_api.py`, and `tests/test_jobs_ml.py`:

- A later weather vintage cannot change an earlier origin's features (`test_ml_features.py`).
- A future PM2.5 value cannot leak into an earlier origin's features (`test_ml_features.py`).
- Altering test values cannot change train-fitted `Imputer`, `StringIndexer` or validation predictions (`test_ml_train.py`).
- Reference labels come from the untouched normal table when building noisy features (`test_ml_features.py`, `test_ml_train.py`).
- Gap/purge logic enforces ≥24 h separation and rejects overlapping splits (`test_ml_train.py`).
- Executed Spark plans contain `SortMergeJoin` (3) and `BroadcastHashJoin` (2) when optimised vs 5 `SortMergeJoin`s when unoptimised, with identical outputs (`test_ml_features.py`).
- Prediction documents match MongoDB validators and unique keys; missing history yields explicit `unavailable` rows (`test_ml_train.py`, `test_forecasts_store.py`, `test_forecast_api.py`).
- Noise robustness reports inference failures, full-cohort coverage, common-cohort error, and omitted conditions (`test_ml_train.py`).

P7 remains incomplete until genuine multi-week P1 history supports a real cluster evaluation. Record any data blocker and acquisition plan rather than demonstrating fabricated predictive performance.
