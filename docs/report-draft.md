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
