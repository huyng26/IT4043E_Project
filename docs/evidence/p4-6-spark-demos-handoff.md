# P4.6 — Diagnostic Spark Coursework Demonstrations (Handoff)

**Branch / Base commit:** `huyng26/p4-6-spark-demos` based on `0065e1b` (uncommitted in worktree `/home/b00l/orca/workspaces/IT4043E_Project/p4-6-spark-demos`).

**Scope & Execution Status:** Code, Kubernetes Job manifests, documentation, and unit/Spark/manifest tests are implemented. **No unit tests, Spark jobs, Docker containers, or cluster workloads were executed on this machine** (strictly static syntax & manifest inspection only, per the no-local-execution standing rule). All tests are marked **NOT RUN** below with exact commands for node A / Azure VMs.

---

## Files Added / Changed

| Path | Action | Summary |
| --- | --- | --- |
| `pyproject.toml` | Modified | Added `pandas==2.2.3`, `pyarrow==17.0.0`, `numpy==1.26.4` to the existing `streaming` optional-dependency extra only |
| `streaming/demos/__init__.py` | Added | Package exports (`DEMO_NAMES`, `DIAGNOSTIC_ISOLATION_NOTE`) |
| `streaming/demos/common.py` | Added | Shared SparkSession factory, HDFS/local evidence bundle writer, formatted physical plan capture (batch + streaming `IncrementalExecution`), Kafka/archive/JSON/Parquet source reader, state-operator metric extractor (`numRowsTotal`, `stateMemory`/`memoryUsedBytes`, `numRowsDroppedByWatermark`), synthetic fixture generator |
| `streaming/demos/output_modes.py` | Added | Demo 1: `append` (Parquet), `update` (`foreachBatch` per-station running counts), and `complete` (bounded `(topic, domain, disposition)` totals via memory sink) |
| `streaming/demos/watermark.py` | Added | Demo 2: event-time 1h PM2.5 tumbling window with configurable `withWatermark` (default `24 hours`), `dropDuplicatesWithinWatermark(["delivery_id"])`, and `numRowsDroppedByWatermark` reporting |
| `streaming/demos/stateful.py` | Added | Demo 3: per-station `GroupedData.applyInPandasWithState` tracking `last_value`, `flatline_count`, `reading_count`, `ewma_value`, `spike_flag` with `ProcessingTimeTimeout`/`EventTimeTimeout` and checkpoint recovery under `checkpoints/diagnostics/stateful/` |
| `streaming/demos/udfs.py` | Added | Demo 4: vectorized `pandas_udf` (`ArrowEvalPython`) vs native Spark Catalyst expressions for PM2.5 band + usability classification, parity check, and repeated timing comparison |
| `streaming/demos/custom_agg.py` | Added | Demo 5: coverage-weighted PM2.5 grouped-aggregate `pandas_udf` (`Series, Series -> float`) in both `groupBy("station_id", "day").agg(...)` (`AggregateInPandas`) and `Window(...).rangeBetween(-23h, 0)` (`WindowInPandas`), with memory-bound documentation |
| `streaming/demos/advanced_agg.py` | Added | Demo 6: `percentile_approx` (p50/p90/p95/p99), `rollup`/`cube` over `(domain, station_id, day)` with `grouping_id`, and rolling 24h `rangeBetween` mean + std (references `streaming/spark_products.py` for pivot/unpivot) |
| `streaming/demos/__main__.py` | Added | Unified CLI: `python -m streaming.demos <demo> --source ... --output-root ... [--available-now \| --max-seconds N]` |
| `deploy/k3s/jobs/spark-demos/kustomization.yaml` | Added | Kustomization in `urban-air` generating `spark-demos-params` ConfigMap (`DEMO`, `SOURCE`, `OUTPUT_ROOT`, `MAX_SECONDS`) |
| `deploy/k3s/jobs/spark-demos/job.yaml` | Added | Client-mode Spark driver Job (`spark-demos`, `spark-driver` SA, `urban-air-quality-spark-k8s:local`, `imagePullPolicy: Never`, `spark-config` mount for executors & History Server) |
| `tests/test_spark_demos_core.py` | Added | Pure-Python unit tests (zero optional deps): formulas, state transitions, source resolution, progress extraction, CLI parsing |
| `tests/test_spark_demos.py` | Added | PySpark + pandas + pyarrow + numpy tests (`SkipTest` if absent): all 6 demos including watermark late-data drop test and stateful checkpoint restart test |
| `tests/test_jobs_spark_demos.py` | Added | Offline PyYAML manifest tests (`skipUnless` PyYAML) validating `deploy/k3s/jobs/spark-demos/` against envelope, security, `spark-config`, and CLI args |
| `docs/streaming.md` | Modified | Appended `## Diagnostic streaming demos (P4.6)` at the end of the document only |
| `docs/evidence/p4-6-spark-demos-handoff.md` | Added | This handoff document |

---

## Course Requirement Coverage (`docs/course-requirements.md`)

| Course Requirement Row | Module & Function | Cluster Evidence Path (`<ROOT> = hdfs://hdfs-namenode:8020/urban-air/diagnostics`) | What to Quote / Screenshot in Report |
| --- | --- | --- | --- |
| **Structured Streaming, various output modes** | `streaming/demos/output_modes.py`: `run_output_modes_demo`, `_run_append`, `_run_update`, `_run_complete` | `<ROOT>/output-modes/<run-ts>/{plan.txt,progress.json,result-sample.json,timings.json,README.md}` and `<mode>/{plan.txt,progress.json}` | Quote the 3 output modes (`append` Parquet sink, `update` `foreachBatch` per-station counts, `complete` bounded `(topic, domain, disposition)` totals), `lastProgress` batch metrics, and formatted plans showing `StateStoreSave` vs stateless append. |
| **Watermarking and late data** | `streaming/demos/watermark.py`: `run_watermark_demo` (`withWatermark`, `dropDuplicatesWithinWatermark`) | `<ROOT>/watermark/<run-ts>/{plan.txt,progress.json,result-sample.json,timings.json,README.md}` | Quote `EventTimeWatermark` + `StreamingDeduplicateWithinWatermark` nodes from `plan.txt`, `eventTime.watermark` and `numRowsDroppedByWatermark` from `progress.json` / `timings.json`, and the isolation note explaining that late data still reaches the raw archive and correction-aware serving path. |
| **State management (stateful operator part)** | `streaming/demos/stateful.py`: `run_stateful_demo`, `build_state_updater`, `update_station_state` (`applyInPandasWithState`) | `<ROOT>/stateful/<run-ts>/{plan.txt,progress.json,result-sample.json,timings.json,README.md}`; checkpoints under `hdfs://.../checkpoints/diagnostics/stateful/` | Quote `FlatMapGroupsInPandasWithState` from `plan.txt`, `numRowsTotal` and `stateMemory` (`memoryUsedBytes`) from `progress.json`, per-station `flatline_count`/`spike_flag` state rows from `result-sample.json`, and checkpoint-restart test output showing state continuity (`flatline_count: 2 -> 4`). |
| **Custom UDFs for business logic** | `streaming/demos/udfs.py`: `build_classify_pandas_udf`, `classify_with_pandas_udf`, `classify_with_native_expr`, `run_udfs_demo` | `<ROOT>/udfs/<run-ts>/{plan.txt,result-sample.json,timings.json,README.md}` | Side-by-side plan excerpt from `plan.txt` showing `ArrowEvalPython` in the `pandas_udf` plan vs pure Catalyst `Project` in the native plan, plus `parity_match: true` and `pandas_udf_mean_seconds` vs `native_spark_mean_seconds` from `timings.json`. |
| **Custom aggregation functions** | `streaming/demos/custom_agg.py`: `build_coverage_weighted_udf`, `daily_coverage_weighted_pm25`, `rolling_window_coverage_weighted_pm25`, `run_custom_agg_demo` | `<ROOT>/custom-agg/<run-ts>/{plan.txt,result-sample.json,timings.json,README.md}` | Quote `AggregateInPandas` (`groupBy`) and `WindowInPandas` (`Window.rangeBetween(-23h, 0)`) from `plan.txt`, weighted vs unweighted sample comparison from `result-sample.json`, and the per-group memory-bound analysis from `README.md`. |
| **Advanced aggregation extras** (`percentile_approx`, `rollup`/`cube`, rolling 24h mean/std) | `streaming/demos/advanced_agg.py`: `station_percentiles`, `rollup_station_day_domain`, `cube_station_day_domain`, `rolling_24h_mean_std`, `run_advanced_agg_demo` (references `streaming/spark_products.py:weather_long,weather_wide` for pivot/unpivot) | `<ROOT>/advanced-agg/<run-ts>/{plan.txt,result-sample.json,timings.json,README.md}` | Quote `percentile_approx` p50/p90/p95/p99 per station, `Expand` + `HashAggregate` operators for `rollup`/`cube` with `grouping_id` subtotals, and `Window` `rangeBetween(-23h, 0)` rolling mean/std handling hour gaps; cross-reference `streaming/spark_products.py` for pivot/unpivot. |

---

## Verification Status

### Static Checks Run Locally

| Command | Result |
| --- | --- |
| `python3 -m py_compile streaming/demos/__init__.py streaming/demos/common.py streaming/demos/output_modes.py streaming/demos/watermark.py streaming/demos/stateful.py streaming/demos/udfs.py streaming/demos/custom_agg.py streaming/demos/advanced_agg.py streaming/demos/__main__.py tests/test_spark_demos_core.py tests/test_spark_demos.py tests/test_jobs_spark_demos.py` | **PASS** (exit 0; see final check below) |
| Static YAML & `tests/test_deploy.py` rule audit of `deploy/k3s/jobs/spark-demos/{kustomization.yaml,job.yaml}` | **PASS** (checked manually against every check in `tests/test_deploy.py`) |

### Tests Written — NOT RUN Locally (Run on Node A / Azure VM)

Per the standing rule prohibiting local test/Spark/Docker execution on this machine, all runtime tests are **NOT RUN**:

1. **Pure-Python & Manifest tests (host or container with PyYAML):**
   ```sh
   python3 -m unittest tests.test_spark_demos_core tests.test_jobs_spark_demos tests.test_deploy -v
   ```
2. **Full Spark demos test suite (inside `urban-air-quality-spark-k8s:local` or Spark test image on Node A):**
   ```sh
   docker run --rm --memory 1800m -v "$PWD":/src:ro -w /src -e PYTHONPATH=/src:/src/tests \
     urban-air-quality-spark-k8s:local \
     python -m unittest tests.test_spark_demos_core tests.test_spark_demos tests.test_jobs_spark_demos -v
   ```
3. **No-extras CI check (confirm clean skips without pyspark/pandas/pyyaml):**
   ```sh
   python3 -m unittest discover -s tests
   ```

---

## Exact `kubectl` Commands to Run on the K3s Cluster

Run one two-executor Spark workload at a time (pause `spark-speed` if memory headroom is tight):

```sh
# Optional: pause speed job during heavy demo runs
kubectl -n urban-air scale deployment/spark-speed --replicas=0

# 1. Streaming output modes (append, update, complete) over live Kafka topics
kubectl -n urban-air delete job spark-demos --ignore-not-found
kubectl apply -k deploy/k3s/jobs/spark-demos
kubectl -n urban-air wait --for=condition=complete job/spark-demos --timeout=15m
kubectl -n urban-air logs job/spark-demos

# 2. Watermark & late data (override DEMO/SOURCE/MAX_SECONDS in kustomization.yaml or via patch/run-job.sh)
# Set DEMO=watermark, SOURCE=air_quality_raw, MAX_SECONDS=60 in deploy/k3s/jobs/spark-demos/kustomization.yaml
kubectl -n urban-air delete job spark-demos --ignore-not-found
kubectl apply -k deploy/k3s/jobs/spark-demos
kubectl -n urban-air wait --for=condition=complete job/spark-demos --timeout=15m
kubectl -n urban-air logs job/spark-demos

# 3. Stateful operator (applyInPandasWithState)
# Set DEMO=stateful, SOURCE=air_quality_raw, MAX_SECONDS=60
kubectl -n urban-air delete job spark-demos --ignore-not-found
kubectl apply -k deploy/k3s/jobs/spark-demos
kubectl -n urban-air wait --for=condition=complete job/spark-demos --timeout=15m
kubectl -n urban-air logs job/spark-demos

# 4-6. Batch demos (udfs, custom-agg, advanced-agg) over batch product Parquet (replace <GEN>)
# Set DEMO=udfs (then custom-agg, then advanced-agg),
#     SOURCE=hdfs://hdfs-namenode:8020/urban-air/batch/live/live/rules-v2/<GEN>/pm25_hourly,
#     MAX_SECONDS=0
kubectl -n urban-air delete job spark-demos --ignore-not-found
kubectl apply -k deploy/k3s/jobs/spark-demos
kubectl -n urban-air wait --for=condition=complete job/spark-demos --timeout=15m
kubectl -n urban-air logs job/spark-demos

# Inspect saved evidence bundles on HDFS
kubectl -n urban-air exec hdfs-namenode-0 -- hdfs dfs -ls -R /urban-air/diagnostics

# Resume speed job
kubectl -n urban-air scale deployment/spark-speed --replicas=1
```

If using Worker 5's helper script (`deploy/k3s/scripts/run-job.sh`), the job directory `deploy/k3s/jobs/spark-demos/` and Job name `spark-demos` match its convention directly.

---

## Known Limitations

- **Untested at runtime so far:** Because local Python/Spark/Docker execution is disabled on this machine, the PySpark 3.5.8 API paths (`dropDuplicatesWithinWatermark` chained with `groupBy(window)` in `append` mode, `applyInPandasWithState` Arrow serialization, `pandas_udf` `AggregateInPandas`/`WindowInPandas`, and HDFS `write_text`) must be verified on Node A first via `tests/test_spark_demos.py`.
- **Watermark window emission on short live runs:** With the default 24-hour watermark delay, a 60-second live Kafka run will populate state and record `eventTime.watermark` in `progress.json`, but will only emit finalized windows to `append` once events span >24 hours in event time. For quick live demonstrations of window emission, pass `--watermark-delay "1 hour"` or run against a multi-day replay/archive source.
- **Grouped-aggregate `pandas_udf` memory:** `custom-agg` buffers an entire group/partition in executor memory (no map-side combiner). Safe for `(station_id, day)` (<=24 rows) and per-`station_id` rolling windows, but not intended for unpartitioned global windows.
- **No MongoDB writes:** By design, none of the diagnostic demos write to serving MongoDB; they leave all authoritative collections untouched.

---

## Requests for Worker 5

- Confirm `deploy/k3s/config/init-hdfs.sh` creates `/urban-air/diagnostics` and `/urban-air/checkpoints/diagnostics` (already listed in `common.md`, noted here for cross-check).
- Confirm `urban-air-quality-spark-k8s:local` includes `pandas==2.2.3`, `pyarrow==17.0.0`, and `numpy==1.26.4` on both driver and executor Python environments (already listed in `common.md`).
- No extra ConfigMap keys, Secrets, or NetworkPolicy ports are needed: `spark-demos` reuses `app-config`, `spark-config`, `spark-driver` SA, Kafka (`kafka:29092`), and HDFS (`hdfs-namenode:8020`).

---

## Doc Updates for the Coordinator

- **`docs/course-requirements.md`**: Update the P4.6 rows in `## Spark skills` (`Custom aggregation functions`, `Custom UDFs for business logic`, `Structured Streaming, various output modes`, `Watermarking and late data`, `State management; exactly-once` stateful operator part, and `Statistics, time series` percentiles/rollup/cube/rolling window) from `Gap`/`Partial` to `Done (code; pending cluster run)` once tests pass on Node A.
- **`docs/current-state.md`**: Add `streaming/demos/` and `deploy/k3s/jobs/spark-demos/` to the implemented Spark surface, noting they are isolated diagnostic jobs pending Node A / cluster execution.
- **`docs/implementation-plan.md`**: Note P4.6 code slice implemented in `streaming/demos/` and `deploy/k3s/jobs/spark-demos/` (gate remains open until Node A / cluster evidence is collected).
- **`docs/README.md`**: No structural change required (`docs/streaming.md` already indexed; its new `## Diagnostic streaming demos (P4.6)` section documents the demos).
