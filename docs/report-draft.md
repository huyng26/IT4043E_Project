# Course report draft — Urban Air Quality Processing and Forecasting

**Status: working draft (not final).** Written against `main` (`5bfcfc8`) to close the
report-only documentation gaps tracked in
[course requirements](course-requirements.md#report-requirements). Historical
numbers are copied strictly from existing evidence documents with their original
dates and limitations; items requiring real-cluster execution are explicitly marked
`[Pending cluster run]` and must be replaced once P1/P3.2–P9 produce live evidence.

---

## 1. Suitability for big data (4V analysis)

Urban air quality monitoring and short-horizon PM2.5 forecasting combine continuous
external ingestion, immutable historical archiving, heterogeneous data contracts, and
unreliable real-world sensor streams. The table and subsections below evaluate the
problem across the four Vs, distinguishing between **full-scope source characteristics**,
**historical observations**, and the **bounded coursework deployment**.

| Dimension | Key drivers in this project | Evidence / planned target |
| --- | --- | --- |
| **Volume** | Global OpenAQ catalog, raw HTTP captures, multi-revision/multi-vintage retention, immutable batch generations, HDFS replication factor 2 | Historical: >8,000 stations / >34,000 sensors (2026-10-20); 21,477 pages → 548,177 envelopes (2026-11-25). Benchmarks: 100k, 1M (5M stretch) synthetic records (`[Pending cluster run]`) |
| **Velocity** | Continuous hourly polling, 6-hour reconciliation, outbox drain, concurrent streaming archive + speed processing | Provisional target: p95 publish-to-serving latency < 2 min. Historical Compose replay: p50 9.9 s, p95 16.7 s, max 18.5 s at 2 s trigger (2026-11-25) |
| **Variety** | Multi-source measurements, modeled weather vintages, spatial catalogs, mixed serialization formats, six distinct timestamp semantics | OpenAQ (`air_quality_raw`, `air_quality_latest`, `source_catalog`) + Open-Meteo (`weather_raw`, 6 hourly variables); JSON/JSONL, base64 wrappers, Parquet, BSON |
| **Veracity** | Duplicates, late corrections, missing intervals, mixed units, unverified localities, adapter bugs, modeled vs. observed weather | Historical remediation: 6,820 of 548,177 envelopes genuinely flagged; 234 of 3,000 regenerated rows were usable PM2.5 (2026-11-25). Paired normal/noisy experiments |

### 1.1 Volume

- **Global source scale and raw retention:** Even partial global scans of OpenAQ
  accumulate substantial metadata and history. In the 2026-10-20 historical check
  ([collectors](collectors.md#historical-source-verification--2026-10-20)), a two-page
  bounded pass recorded 43 parameters, 1,000 stations, 2,809 sensors, and 388 source
  locality labels, while a later checkpoint exceeded 8,000 stations and 34,000 sensors.
  During the 2026-11-25 remediation
  ([data quality](data-quality.md#historical-verification--2026-11-25)), re-deriving
  21,477 captured HTTP pages produced 548,177 source envelopes (and required repairing
  541,357 stale unpublished outbox rows).
- **Storage amplification from immutability:** Because the Lambda design forbids
  overwriting raw bytes, revisions, or weather vintages, the same station-hour can
  exist across raw Kafka-archived Parquet files, multiple revision documents, multiple
  weather forecast vintages, and multiple immutable batch generations. On K3s, HDFS
  replication factor 2 doubles persisted block footprint across the two 128-GiB managed
  data disks ([deployment](deployment.md#storage-design)).
- **Bounded sample vs. scaling benchmarks:** To stay within the USD 80 Azure credit
  ceiling and two-node cluster envelope, the core experiment targets a bounded sample
  of roughly 20–50 stationary PM2.5 stations and 30 days of observations (extending
  toward 90 days only if feasible). Distributed scaling is evaluated separately using
  expanded synthetic workloads of 100,000 and 1,000,000 records (5,000,000 stretch)
  in `bench/`, which are explicitly excluded from real forecast training history.

### 1.2 Velocity

- **Ongoing ingestion and backfill:** Collectors poll OpenAQ latest endpoints hourly
  per parameter (with a 7-day lookback), trigger detail fetches on change with 6-hour
  reconciliation and a 48-hour correction lookback, refresh the global inventory
  daily, drain the outbox continuously (5-second idle delay), and poll Open-Meteo
  hourly per deduplicated stationary coordinate
  ([collectors](collectors.md#current-schedule-and-source-semantics)).
- **Decoupled concurrent consumers:** Kafka (three partitions per topic in the K3s
  manifests) decouples rate-limited polling from two independent streaming consumers:
  the byte-exact raw archiver (`streaming/archive.py`) and the Structured Streaming
  speed layer (`streaming/speed.py`), plus isolated replay streams for paired
  experiments.
- **Latency expectations:** The provisional target is p95 publication-to-serving
  latency below 2 minutes under a documented replay rate
  ([architecture](architecture.md#workload-targets)). A historical Compose-only replay
  on 2026-11-25 measured p50 9.9 s, p95 16.7 s, and max 18.5 s using a 2-second
  trigger and 300 records/batch; K3s measurements under documented replay rates remain
  `[Pending cluster run — P3/P4/P8]`.

### 1.3 Variety

- **Heterogeneous domains and semantics:** The pipeline merges observed, period-based
  air quality measurements (`air_quality_raw`), instant source snapshots with no
  reporting period (`air_quality_latest`), spatial/relational catalog records
  (`source_catalog`, including mobile and stationary sensors and GeoJSON coordinates),
  and gridded, modeled weather forecasts (`weather_raw`: `temperature_2m`,
  `relative_humidity_2m`, `surface_pressure`, `wind_speed_10m`, `wind_direction_10m`,
  and `precipitation` across fetch vintages).
- **Multiple formats and storage engines:**
  - Canonical UTF-8 JSON/JSONL on source APIs, Kafka, and frozen snapshots (with
    base64-encoded raw bytes and SHA-256 checksums in snapshot rows and wrapper v2).
  - Checksummed Parquet binary archives with chained JSON offset manifests in HDFS,
    plus date-partitioned Parquet tables for batch products and ML features.
  - BSON documents in MongoDB across three isolated roles (collector control, live
    serving, experiment), retaining fixed-width microsecond UTC ISO strings because
    BSON UTC dates carry only millisecond precision
    ([data contracts](data-contracts.md#mongodb-storage)).
  - Parquet + `summary.json` for optional GraphFrames station graph outputs (`bench/`).
- **Multiple time axes:** Records distinguish `period_start`/`period_end`,
  `valid_time`, `collected_at`, `available_at`, nullable `issue_time`, `ingested_at`,
  and Kafka transport coordinates so event-time analytics and causal as-of weather
  joins (`available_at <= origin`) do not conflate observation time with fetch time.

### 1.4 Veracity

- **Unreliable, evolving real-world inputs:** Real sensor feeds contain duplicate
  deliveries, delayed/out-of-order arrivals, missing intervals, mixed unit spellings
  (`ug/m3`, `µg/m³`, `μg/m³`, `mg/m3`, and unsupported units such as `ppm`/`ppb`),
  negative or `null` revisions that must retract earlier usable values, non-PM2.5
  pollutants sharing the same pipeline, and optional/unverified locality labels.
- **Concrete historical defect evidence:** Before commit `5bf84c9`, the collector
  treated OpenAQ `flagInfo: {"hasFlags": false}` as flagged. Re-deriving the captured
  pages showed 6,820 of 548,177 envelopes were genuinely flagged, and in the matching
  regenerated 3,000-row sample only 234 rows were usable PM2.5 observations. Retaining
  raw HTTP captures made full re-derivation possible without re-querying OpenAQ.
- **Modeled weather caveat and controlled experiments:** Open-Meteo supplies modeled
  gridded weather, not co-located sensor measurements, and historical weather fetched
  retrospectively cannot be treated as known at past forecast origins. To quantify
  preprocessing quality objectively without inventing ground truth, the project runs
  paired normal/noisy experiments (`rules-v2`, `warnings-v1`) on both domains, keeping
  fault labels inside an evaluator-only manifest isolated from processors.

### 1.5 Why a distributed stack — and honest scope limits

A single bounded 20–50 station, 30-day PM2.5 extract would easily fit in RAM on one
machine and could be processed with plain Python or SQLite. Using Kafka, HDFS,
PySpark, MongoDB, and K3s here is justified by the **architectural requirements** of
the full problem — continuous ingestion at global catalog scale, byte-exact immutable
archiving with replayable batch rebuilds, multi-join causal feature engineering
(`SortMergeJoin` + `BroadcastHashJoin`), and reproducible 100k–1M record optimization
benchmarks — rather than by claiming that a tiny 30-day sample is already terabyte
scale. Likewise, the two-node K3s cluster is a budgeted demonstration platform, not a
highly available production deployment.

---

## 2. Lessons learned (11 categories — draft)

Each entry follows the four-part template from
[course requirements](course-requirements.md#lessons-learned). Real historical
observations are dated; metrics that depend on the Azure K3s cluster or a real P1
snapshot are marked `[Pending cluster run]` and must be filled in before final
submission.

### Lesson 1: Data Ingestion — Preserve Raw Captures and Resolve Revisions Before Filtering

**Problem Description**
- External air quality feeds (OpenAQ) mix multiple pollutants, unit aliases, optional
  flags, and late corrections across thousands of sensors.
- Before commit `5bf84c9`, the collector adapter misinterpreted OpenAQ
  `flagInfo: {"hasFlags": false}` as a flagged observation, while real feeds also
  contained `µg/m³` spellings missed by `injector-v1` and late corrections that
  retract earlier readings to `null` or negative values.
- Treating every `hasFlags: false` record as flagged collapsed usable PM2.5 counts,
  and discarding unusable records before revision resolution would have let superseded
  older readings remain visible.

**Approaches Tried**
1. *Parse-and-discard raw HTTP bodies at ingestion* — saves storage, but any adapter
   bug forces re-querying rate-limited external APIs and loses historical proof of what
   the source actually returned.
2. *Filter invalid/null values before selecting the latest revision* — simple, but a
   valid retraction (`value: null` or `-5`) gets dropped and fails to retract an
   earlier usable value.
3. *Stage raw HTTP captures and select revisions before usability checks* — uses more
   storage and adds a revision projection, but enables offline re-derivation and exact
   retraction semantics.

**Final Solution**
- Stored raw HTTP responses in `raw_responses` alongside `collector_outbox`
  provenance, fixed the OpenAQ flag check in `5bf84c9`, and enforced revision
  selection by greatest `(collected_at, revision_hash)` (with `ingested_at` tie-break)
  before usability filtering in `streaming/measurements.py` and `rules-v2`. Added
  `injector-v2` to support `µg/m³` and `μg/m³` aliases.
- **Historical metrics (2026-11-25, local remediation):** re-derived 21,477 captured
  pages into 548,177 envelopes (6,820 genuinely flagged); repaired 541,357 stale
  unpublished outbox rows with a verified backup; the regenerated 3,000-row sample
  yielded 234 usable PM2.5 observations. Real bounded P1 snapshot coverage:
  `[Pending real P1 collection — P1.1/P1.2]`.

**Key Takeaways**
- Never discard raw provider responses before the ingestion contract stabilizes.
- Separate *accepted* (trusted identity, allowed to supersede prior revisions) from
  *usable* (safe to enter aggregates and ML training).
- Always re-verify adapter assumptions against real source payloads, not only
  hand-written fixtures.

### Lesson 2: Data Processing with Spark — Keep Computation Distributed and Time-Exact

**Problem Description**
- Batch rebuilds (`streaming/spark_products.py`), speed micro-batches, and MLlib
  feature pipelines (`ml/features.py`) must run inside a small cluster with a 1–1.5 GiB
  driver and two 3-GiB working-memory executors.
- Naive `collect()` to the driver risks OOM on larger windows, repeated actions
  recompute expensive shuffles, and Spark's row-based `lag()` silently shifts lags
  across missing-hour gaps.
- Without explicit join-strategy control, adaptive planning can also mask whether a
  multi-join optimization actually used broadcast vs. sort-merge joins.

**Approaches Tried**
1. *Collect transformed DataFrames to the driver and write/window in Python* — easy to
   prototype, but breaks driver memory bounds and defeats distributed execution.
2. *Row-count `F.lag()` over `(station_id, hour_epoch)`* — fast, but when an hour is
   missing, `lag(1)` silently reads 2 hours ago instead of `null`.
3. *Executor-partition writes, explicit `persist(MEMORY_AND_DISK)`/`unpersist()`, and
   epoch-second `rangeBetween` windows* — keeps memory bounded on the driver and
   preserves exact temporal semantics across gaps.

**Final Solution**
- Implemented executor-partition MongoDB writes, `persist(MEMORY_AND_DISK)` with
  explicit `unpersist()` in batch processing, and `rangeBetween` on epoch seconds in
  `ml/quality_features.py` (unioned with explicit origin placeholders so missing hours
  stay `null`). In `ml/features.py`, saved both unoptimized (5 `SortMergeJoin`s) and
  optimized (2 `BroadcastHashJoin`s + 3 `SortMergeJoin`s with partition pruning and
  pre-shuffle vintage slimming) formatted physical plans into `plans.txt`.
- **Metrics and results:** synthetic Spark parity and plan assertions are implemented
  in `tests/test_batch_spark.py` and `tests/test_ml_features.py`; executed two-node
  cluster plans and executor timings: `[Pending cluster run — P4/P5/P7]`.

**Key Takeaways**
- Never use row-based `lag()` on irregular time series; use range windows on epoch
  seconds and keep gaps explicit as `null`.
- Treat driver memory as a scarce resource: write from executors via `foreachPartition`
  / `foreachBatch` rather than calling `collect()`.
- Always inspect executed physical plans (`explain("formatted")`) instead of assuming
  a hint changed the plan.

### Lesson 3: Stream Processing — Idempotency over At-Least-Once and Separating Diagnostics

**Problem Description**
- Kafka and Spark Structured Streaming provide at-least-once delivery across retries
  and driver restarts, while MongoDB runs as a single instance without assuming
  multi-document replica-set transactions across collections.
- Meanwhile, coursework requires demonstrating streaming output modes (`append`,
  `update`, `complete`), watermarks, and stateful processing (`applyInPandasWithState`),
  yet dropping late records at a watermark would break correction-aware PM2.5 serving.
- Naive counter increments or watermark drops in the live pipeline would cause
  duplicate drift after crashes or silently drop late source corrections.

**Approaches Tried**
1. *Increment counters directly on each incoming stream message* — duplicates after a
   restart inflate counts and skew hourly means.
2. *Put a single watermark directly on the authoritative speed query* — satisfies the
   watermark requirement in one place, but silently drops late corrections that must
   still retract published means.
3. *Idempotent, guarded writes keyed by deterministic identity + separate diagnostic
   demo queries* — guarantees restart-safe authoritative state while still
   demonstrating every streaming primitive cleanly.

**Final Solution**
- Implemented authoritative speed writes via `foreachBatch` (`streaming/speed.py`,
  `streaming/speed_core.py`) writing insert-only `speed_facts` and single-document
  conditional updates in `key_dependencies` (recomputing every count from unique facts,
  never incrementing counters), with distinct checkpoints per query/dataset/rule
  version. Isolated `append`/`update`/`complete`, watermarking, and
  `applyInPandasWithState` inside `streaming/demos/`.
- **Historical metrics (2026-11-25, Compose v1):** synthetic PM2.5 (72 source records,
  76 deliveries published twice) yielded 152 receipts and 76 deduplicated decisions;
  a real 3,000-envelope sample (2,996 deliveries) was manually stopped after 745
  decisions and resumed to 2,996 with zero logical duplication. Automated K3s
  crash/restart evidence: `[Pending cluster run — P4/P8.3]`.

**Key Takeaways**
- In Spark Streaming, idempotent deterministic sinks paired with checkpoints are far
  simpler and more reliable than attempting end-to-end distributed transactions.
- Never let a diagnostic watermark block the authoritative archive or correction path.
- Keep `speed_facts` insert-only so aggregates can always be recomputed cleanly.

### Lesson 4: Data Storage — Match Format and Engine to Access Pattern and Precision

**Problem Description**
- The platform needs byte-exact replayable archives (including malformed UTF-8/JSON),
  fast columnar scans for Spark batch/ML jobs, indexed low-latency queries for the
  API, and deterministic microsecond ordering for revisions and weather vintages.
- BSON UTC `Date` values in MongoDB store only **millisecond** precision, which can
  collapse distinct microsecond timestamps (`collected_at` / `available_at`) and alter
  revision ordering. Also, using arbitrary input keys (variable/flag names) as MongoDB
  field names risks schema drift and illegal BSON characters.

**Approaches Tried**
1. *Store everything in MongoDB as parsed JSON* — corrupt bytes cannot be preserved
   byte-for-byte, and large analytical scans contend with serving queries.
2. *Order revisions strictly using BSON UTC dates* — loses sub-millisecond precision
   and causes subtle order mismatches between Python/Spark and MongoDB.
3. *Split cold/raw storage (HDFS Parquet) from hot serving (MongoDB BSON) with
   fixed-width microsecond UTC strings* — preserves exact bytes, fast scans, and
   consistent ordering across engines.

**Final Solution**
- Stored raw Kafka payloads in HDFS as checksummed Parquet binary columns partitioned
  by ingestion date (`streaming/archive.py`), batch products and ML features as
  Parquet partitioned by event/origin date, and bounded serving views in MongoDB across
  three distinct databases (`urban_air_quality_collector`, `urban_air_quality`,
  `urban_air_quality_quality`). Retained fixed-width microsecond UTC ISO text for
  revision/vintage ordering, stored input-derived variable/flag names as values rather
  than field names, and published immutable batch generations through an atomic CAS
  pointer (`active_generations`).
- **Metrics and results:** strict MongoDB JSON Schema validators and unit tests pass
  with fakes; real HDFS disk usage and compression ratios:
  `[Pending cluster run — P3.3/P3.7/P5]`.

**Key Takeaways**
- Keep raw immutable history in a columnar archive (HDFS Parquet) and serving
  projections in MongoDB — neither replaces the other.
- Watch out for timestamp precision truncation when crossing Python, Spark, and BSON.
- Separate ingestion-date partitioning (raw archive) from event-date partitioning
  (derived products and ML features).

### Lesson 5: System Integration — Durable Outbox, Backoff, and Exact Topic Allowlists

**Problem Description**
- Collectors communicate with rate-limited external APIs (OpenAQ, Open-Meteo), MongoDB,
  and Kafka; downstream Spark jobs subscribe to either live or experiment topics.
- Earlier integration surfaced two risks: marking a row published before receiving a
  Kafka ACK risks silent loss on crash, and matching experiment topics via string
  prefixes risks drift between CLI publishers, Spark dispatchers, and topic-creation
  scripts (an explicit mismatch noted in `docs/current-state.md`).

**Approaches Tried**
1. *Publish directly to Kafka inside the HTTP fetch loop* — tight coupling; a Kafka
   blip fails the fetch and wastes external API quota.
2. *Prefix-based topic allowlists (e.g., `quality_replay_*`)* — permits typos and
   accidental cross-subscription between wrapper v1 (`quality_replay_raw`) and wrapper
   v2 (`quality_replay_normal`/`_noisy`).
3. *Transactional/durable outbox with ACK tracking + single shared exact topic
   allowlist* — decouples fetching from Kafka and eliminates topic drift.

**Final Solution**
- Implemented `collector_outbox` (storing envelope, topic/key, and ACK coordinates,
  marking published only after broker ACK) plus `collector_jobs` leases and
  `api_budgets` shared request reservations with HTTP 429 deferral/backoff. Defined one
  exact `EXPERIMENT_TOPICS` allowlist in `streaming/quality/contracts_v2.py` shared by
  replay, Spark speed, and `deploy/k3s/config/create-topics.sh`. Used stable K8s
  internal service DNS for inter-service calls.
- **Metrics and results:** exact allowlist and mode/topic contradiction checks pass in
  `tests/test_quality_paired.py` and `tests/test_speed_core.py`; live K3s integration
  and outbox lag: `[Pending cluster run — P3.3/P4]`.

**Key Takeaways**
- An outbox decouples external API budgets from message-broker availability.
- Prefer exact, single-sourced topic allowlists over prefix matching whenever schemas
  or isolation boundaries differ.
- Reject mismatched `(mode, topic, run_id)` wrappers explicitly instead of silently
  coercing them.

### Lesson 6: Performance Optimization — Measure Executed Plans Before Tuning

**Problem Description**
- With only 2 executor pods (1 vCPU / 3 GiB working memory each) and a 2-minute p95
  latency target, unnecessary shuffles, unpruned date scans, oversized weather vintage
  arrays, or mismatched `spark.sql.shuffle.partitions` can quickly starve the cluster.
- Claiming an optimization solely because a hint or config flag was set is misleading
  because AQE can override join strategies or shuffle partitions at runtime.

**Approaches Tried**
1. *Rely on default Spark settings and unpruned joins* — simplest, but shuffles full
   weather vintage arrays and skips broadcast joins when `autoBroadcastJoinThreshold`
   is misconfigured.
2. *Benchmark isolated optimizations on 100k and 1M synthetic records with saved plans*
   — separates cold vs. warm runs, logs scan/shuffle/spill MiB and executed plans, and
   prevents speculative claims.

**Final Solution**
- Built `ml/features.py` with early date-partition pruning, pre-shuffle weather vintage
  slimming, and broadcast dimension hints (with `optimised=False` comparison mode), and
  implemented `bench/` (`generate.py`, `run.py`, `report.py`) to compare partition
  pruning, dynamic partition pruning, `bucketBy("station_id")` joins, caching
  (`MEMORY_ONLY` vs. `MEMORY_AND_DISK` vs. none), join strategies, AQE, and shuffle
  partition sweeps.
- **Historical metrics (2026-11-25, Compose replay):** p50 9.9 s, p95 16.7 s, max
  18.5 s (2 s trigger, 300 records/batch). K3s 100k / 1M benchmark tables and cold/warm
  timings: `[Pending cluster run — P8.2]`.
- **Cluster metrics (2026-12-21, single-node K3s):** the speed job fell behind because one
  PM2.5 record could cause 51 separate journaled MongoDB writes. Grouping them into 3 raised
  full-batch throughput from 7.6 to 34.9 records/s (about 4.6 times). The ingest stage fell
  from 852 s to 186–242 s, while the unchanged recompute stage stayed at about 60 s. A batch
  rebuild of 1.81 million records then covered the old backlog, and speed lag reached 0.
  Weather records have one key each and did not benefit: a live weather round still ran at
  about 22 records/s against 29 arriving, and its mean delay peaked at 14.5 minutes.
  Following 50 places instead of 894 cut a round to 5,801 records, fully served in about 4
  minutes (mean delay 82–154 s; the 30-second batch target is still missed during a round).
  Method, limits and rejected options:
  [speed optimization evidence](evidence/speed-optimization-2026-12-21.md).

**Key Takeaways**
- Find the slow stage before tuning: here it was the number of durable writes, not Spark.
- Slim nested arrays *before* a shuffle join (for example, keeping only `available_at`
  and usable canonical values from weather vintages).
- Separate cold (first-run) from warm timings and record that a slower optimization is
  still a valid result.
- Tie every performance figure to an exact commit, workload hash, hardware profile, and
  executed Spark plan.

### Lesson 7: Monitoring & Debugging — Lightweight Observability Fits Small Clusters

**Problem Description**
- Debugging distributed pipelines requires visibility into pod CPU/RAM, disk headroom,
  Kafka consumer lag, Spark stage/SQL plans after a batch job exits, and API health —
  without burning half of the two-node cluster's memory on the monitoring stack itself.
- Previously, when the `hasFlags: false` bug struck, root-cause analysis depended on
  being able to inspect captured payloads, decision flags, and job logs together.

**Approaches Tried**
1. *Run a full permanent Prometheus + Grafana + exporter stack alongside all Spark jobs*
   — rich dashboards, but consumes extra memory (`~0.23 vCPU`, `0.58 GiB` request,
   `1.47 GiB` limit per `tests/test_deploy.py`) on an already tight cluster.
2. *Lightweight baseline (always on) + optional Prometheus/Grafana overlay* — keeps
   core resource footprint low while offering full dashboards when no second heavy
   Spark job is running.

**Final Solution**
- Configured compressed rolling Spark event logs on HDFS paired with a lightweight
  Spark History Server (`50 mCPU / 512 MiB` request) so finished batch/ML jobs remain
  inspectable after driver exit, driver UI services on port 4040, `speed_batches`
  metrics in MongoDB (14-day TTL, read by monitoring for staleness checks), and
  `check-health.sh` / `collect-evidence.sh` scripts. Kept Prometheus, Grafana, and
  exporters in `deploy/k3s/monitoring/` as an optional overlay.
- **Metrics and results:** offline manifest headroom verified by `tests/test_deploy.py`
  (monitoring overlay: 0.23 vCPU, 0.58 GiB request, 1.47 GiB limit); live screenshots,
  Kafka lag logs, and Prometheus memory readings: `[Pending cluster run — P3.7/P8]`.

**Key Takeaways**
- Persist Spark event logs to HDFS from day one; transient driver UIs vanish as soon as
  a batch job finishes.
- Keep monitoring optional and budgeted separately on resource-constrained clusters.
- Always record scriptable JSON/text snapshots (`collect-evidence.sh`) rather than
  relying only on manual UI screenshots.

### Lesson 8: Scaling — Plan Capacity and Cost Before Provisioning Cloud VMs

**Problem Description**
- The project runs under a hard Azure credit limit of USD 100, with a planned spending
  ceiling of USD 80 across a 14-day operating window (6–8 hours/day), while requiring a
  real multi-node Kubernetes deployment with HDFS replication 2 and two Spark executors
  on separate nodes.
- Running managed AKS, a paid load balancer, ACR, or leaving VMs allocated overnight
  (note: stopped-but-allocated VMs still bill compute) would rapidly exhaust the credit.

**Approaches Tried**
1. *Managed AKS + ACR + concurrent speed, batch, and ML Spark jobs* — convenient, but
   exceeds the USD 80 ceiling and the RAM envelope of small student-tier VMs.
2. *Self-managed K3s on two `Standard_D4as_v5` VMs (4 vCPU / 16 GiB each), local
   imported images, daily deallocation, and one heavy Spark job at a time* — fits the
   budget and still proves two-node execution and replication.

**Final Solution**
- Designed a two-node K3s topology (`8 vCPU / 32 GiB` total; `~3.5 vCPU / 15 GiB`
  allocatable per node after `system-reserved`/`kube-reserved`), leaving `~1.55 vCPU`
  and `~4.75 GiB` at listed limits (before the optional monitoring overlay). Added
  `run-job.sh --pause-speed` so batch/ML/benchmark jobs do not compete with the live
  speed job, automated daily auto-shutdown, `deploy/azure/stop.sh` verifying
  deallocation state, and cost-alert thresholds at USD 40, 60, and 70.
- **Planning estimate (2026-12-02, East US PAYG, not yet billed):** USD 56–71 total
  over 14 days (2 × `D4as_v5` for 84–112 h: USD 28.90–38.53; disks: ~USD 13.26;
  static IPs: ~USD 3.36; variance/misc: USD 10–15). Actual measured VM hours, peak
  CPU/RAM, and Azure bill: `[Pending cluster run — P3.2/P3.7/P8]`.

**Key Takeaways**
- On small clusters, **time-multiplexing** heavy jobs (pausing streaming during batch/ML
  runs while keeping the lightweight raw archiver running) is safer than
  oversubscribing RAM.
- Always **deallocate** Azure VMs (not merely stop inside the OS) and verify power
  states, remembering that managed disks and static IPs continue accruing charges.
- Validate total *and* per-node resource placement offline before provisioning.

### Lesson 9: Data Quality & Testing — Prevent Label Leakage and Be Honest About Fakes

**Problem Description**
- Evaluating a controlled-noise pipeline and ML robustness creates a subtle trap: if
  processors can read fault labels or if expected answers are generated by running the
  same rules being tested, bugs cancel out and accuracy looks artificially perfect.
- Similarly, empty denominators (e.g., zero repairable records in a small preset) turn
  into misleading `0%` or `100%` scores if handled naively, and passing unit tests on
  in-memory fakes can be mistaken for real-cluster proof.

**Approaches Tried**
1. *Embed fault annotations inside replay messages and derive expectations by calling
   `rules_v2`* — convenient, but violates isolation and masks rule bugs.
2. *Strict separation: label-free `run.json`/`replay.jsonl`, private
   `evaluator/manifest.json`, hand-written expectations, and AST/directory-deletion
   tests* — enforces honest grading at the cost of maintaining a small independent copy
   of canonical units in the injector.

**Final Solution**
- Built `streaming/quality/paired_run.py` to read only `run.json` and `replay.jsonl`,
  backed by tests confirming no processing module imports the builder or evaluator and
  that decisions stay identical after deleting `evaluator/`. Represented every
  empty-denominator rate as `{"value": null, "reason": ...}`. For ML, evaluated
  `normal`, `noisy_untreated`, and `noisy_preprocessed` features against the *same*
  untouched normal-reference labels, reporting `inference_failures` and common-cohort
  metrics.
- **Metrics and results:** unit suite passes locally with fakes and synthetic snapshots
  (including mutation checks where widening humidity bounds to `0–1000` failed 2 tests
  and disabling conflicting-redelivery detection failed 1 test, per
  [P2 handoff](evidence/p2-paired-quality-handoff.md)). Real-snapshot paired quality
  and real-history ML robustness: `[Pending real data run — P1/P2/P7]`.

**Key Takeaways**
- Test isolation mechanically (AST import checks + deleting `evaluator/`), not only by
  convention.
- Never report a synthetic or fake-service test as real-world integration evidence, and
  never hide a zero denominator behind `0` or `1`.
- Treat `normal` as a control baseline, not guaranteed clean truth — real sources
  already contain natural defects.

### Lesson 10: Security & Governance — Least Privilege and Explicit Public Allowlists

**Problem Description**
- Deploying Kafka, MongoDB, HDFS, Spark UIs, and Grafana on cloud VMs exposes data and
  control planes if ports are left public, while the local Docker Compose setup runs
  without MongoDB authentication for developer convenience.
- On the API side, returning raw evaluator reports or `delivery_id` values (such as
  `...:r12:correction`) would leak internal fault labels to clients, and mispointing an
  experiment job at the live database would corrupt live serving facts.

**Approaches Tried**
1. *Expose service ports or return full evaluation/MongoDB documents directly* — fast
   to wire up, but leaks credentials/labels and widens the attack surface.
2. *Private-only cluster networking via SSH tunnel, scoped credentials, explicit API
   allowlists, and hard database-scope guards* — adds manifest/schema boilerplate but
   blocks accidental exposure and cross-scope contamination.

**Final Solution**
- Kept real credentials out of Git (`.env.example`, `deploy/k3s/secrets/*.env.example`;
  `0600` kubeconfig). Restricted Azure NSG inbound traffic to SSH from `OPERATOR_CIDR`
  only (key auth, no passwords), accessing all UIs and APIs through
  `deploy/azure/tunnel.sh`. Assigned `mongo-reader` read-only privileges for the API
  and optional exporter, denied Secret reads to the Spark driver role, rejected live
  database names/marker collections when initializing experiment databases, and enforced
  explicit allowlists in `api/reports.py` (`EVALUATION_FIELDS`) and `api/schemas.py`
  while stripping `delivery_id`s in `api/quality.py` and `api/report_builder.py`.
- **Metrics and results:** boundary and path-traversal/symlink tests pass in
  `tests/test_api_core.py` and `tests/test_api_routes.py`; live NSG/RBAC/tunnel
  verification: `[Pending cluster run — P3.2]`.

**Key Takeaways**
- Never promote an unauthenticated local Docker Compose config directly to the cloud.
- Guard live vs. experiment databases in code (including rejecting marker collections),
  not only via naming conventions.
- Use explicit allowlists — never denylists — at every API and report boundary.

### Lesson 11: Fault Tolerance — Fenced Commits, Explicit Gaps, and Honest Fallbacks

**Problem Description**
- In a single-broker, single-NameNode, single-MongoDB cluster without multi-document
  transactions, crashes can happen mid-archive (before file close, after rename before
  manifest commit, or after commit before checkpoint), mid-batch generation, or between
  Kafka retention expiry and archival.
- Additionally, a trained ML model on noisy or limited history may fail to beat a
  trivial baseline, or a station may lose all recent PM2.5 readings at inference time.

**Approaches Tried**
1. *Trust HDFS replication factor 2 as a backup and advance cutoffs using Kafka
   consumer checkpoints* — misses NameNode/resource-group failure and risks skipping
   unarchived or expired Kafka ranges.
2. *Always serve the trained ML model and backfill missing history via interpolation*
   — hides degraded accuracy and fabricates observations.
3. *Fenced archive commits with chained manifests, immutable batch generations,
   explicit backup procedures, and gated serving fallbacks* — fails visibly instead of
   silently corrupting state.

**Final Solution**
- Implemented fenced commits in `streaming/archive.py`: write staged Parquet → checksum
  → rename under `raw/` → publish numbered manifest `N+1` linking the SHA-256 of `N`
  (startup claim stops stale writers; any missing Kafka offset range raises `GapError`
  and blocks cutoff advancement). Published batch views as immutable generations via an
  atomic CAS pointer (`active_generations`), with explicit invalidations so old batch
  values cannot reappear after a null correction. Configured UUID-mounted, immutable
  `/data` directories on Azure VMs (surviving VM deletion) plus stop-session NameNode
  image and MongoDB dump backups. In `ml/train.py` and `ml/predict.py`, required the
  `GBTRegressor` to beat persistence MAE overall and on at least 75% of evaluable
  horizons on validation (otherwise serving `persistence:<model_id>`), and emitted
  `quality_status = "unavailable"` (`prediction_ug_m3 = null`) when 24 h PM2.5 coverage
  is zero.
- **Metrics and results:** unit/synthetic tests cover archive fencing, gap blocking,
  generation publication, and ML promotion/fallback; real K3s pod-kill, archive
  crash/restart, and backup-restore drills: `[Pending cluster run — P3.6/P8.3]`.

**Key Takeaways**
- HDFS replication factor 2 protects against losing one DataNode disk, **not** against
  losing the NameNode, a bad script, or deleting the cloud resource group.
- A processed Kafka offset is not proof of archival; bind batch cutoffs to verified
  archive manifests and treat offset gaps as hard stops.
- Silent degradation is worse than an honest `unavailable` or `persistence:` fallback.
