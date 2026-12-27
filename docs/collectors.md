# Collection and source operation

**Implemented:** global OpenAQ collection and independent Open-Meteo polling.
**Implemented P1.1 tooling:** an explicit station and history profile for bounded
PM2.5 collection and its mapped weather locations.
**Implemented P1.3/P1.4 tooling:** bounded, deterministic multisource snapshot
export/import from frozen outbox objects or captured envelope bytes.
**Implemented P1.2 tooling:** an offline coverage and weather availability
report for a verified snapshot.
**Remaining P1 evidence:** a verified real-source snapshot and measured coverage.

## Ownership and flow

Collectors fetch source data, capture responses and stage a durable outbox in
`MONGO_COLLECTOR_DATABASE` (default `urban_air_quality_collector`). They publish
source envelopes/catalog to Kafka. Spark writes serving facts into
`MONGO_DATABASE` (default `urban_air_quality`).

Do not query collector-control state as product history. `cities` and `history`
read serving data; discovery, backfill and status use collection state.

## Existing Compose startup

Create `.env` without overwriting an existing file, then set `OPENAQ_API_KEY`:

```sh
if [ ! -f .env ]; then cp .env.example .env; fi
docker compose --profile collectors up -d --build --wait
docker compose logs -f crawler spark
```

The collectors/pipeline profiles start MongoDB, Kafka, topic initialization,
crawler and live Spark. Credentials are injected at runtime. Configuration is
mounted read-only; restarting the crawler applies edited settings.

```sh
docker compose stop crawler
docker compose --profile collectors up -d
```

Named volumes retain state. Host MongoDB/Kafka ports bind to loopback. Containers
use service DNS names. The existing local setup has no MongoDB authentication;
it must not be exposed publicly on Azure.

## Existing host CLI

Install dependencies using the root README. Start MongoDB/Kafka before collection
with publication:

```sh
docker compose --profile kafka up -d --wait
.venv/bin/python -m collectors init-db
.venv/bin/python -m collectors discover --max-pages 2
.venv/bin/python -m collectors status
.venv/bin/python -m collectors run --source all --publish
```

A partial discovery is not a completed global inventory. Run Spark separately as
described in [streaming](streaming.md); publication alone does not create serving
facts. A custom `--config PATH` precedes the subcommand.

| Command | Meaning |
| --- | --- |
| `discover` | Resume global catalog scan; `--refresh` requests a fresh scan |
| `poll --source all --max-jobs 10` | Bounded job execution pass |
| `run --source all --publish` | Continuous scheduler and publisher |
| `backfill --start ... --end ...` | Queue fixed historical windows |
| `collect-bounded --profile PATH` | Stage a fixed PM2.5 selection and fetch weather for its stations |
| `publish --limit 1000` | Drain a bounded number of pending outbox rows |
| `recover` | Restage incomplete captured responses |
| `migrate` | Queue legacy data through Kafka; does not delete old data |
| `status` | Inspect progress, pending jobs and failures |
| `cities --country VN --limit 100` | Bounded serving catalog query |
| `history --station ID --start ... --end ...` | Detailed serving history |

Use explicit UTC ISO timestamps and an actual source-qualified station ID.
Avoid queuing unrestricted global history merely to test a command.

## Current schedule and source semantics

| Work | Configured behavior |
| --- | --- |
| Inventory | All returned parameters/locations, daily |
| Latest sweep | Hourly per parameter, frozen seven-day observation lookback |
| Detail | Triggered by latest changes; six-hour reconciliation |
| Initial detail | Recent 24 hours |
| Correction lookback | 48 hours, bounded 24-hour source windows |
| Backfill | Explicit jobs; default configured horizon 90 days |
| Weather | Hourly per deduplicated stationary coordinate |
| Outbox | Continuous drain, five-second idle delay |

Inventory retains mobile sensors, missing locality and unsupported periods.
Weather mapping uses stationary coordinates rounded to two decimal places by
default; station identity remains independent of this mapping.

OpenAQ latest snapshots lack reporting intervals. They use
`air_quality_latest`/`source_latest`, not invented hourly observations.
Detailed measurements drive PM2.5 products. Old corrections depend on reconciliation
or explicit backfill, not only the latest sweep.

Configured weather uses `gfs_seamless`, two past/two forecast days, and temperature,
humidity, surface pressure, wind speed/direction and precipitation. Preserve
original units, null/zero, model, valid time and fetch availability. Unknown issue
time stays null. Downtime catch-up is bounded by the adapter; full historical
weather/archive acquisition remains separate work.

## PM2.5 source cascade: OpenAQ → WAQI → Open-Meteo Air Quality

OpenAQ coverage is uneven, so each city grid point (the weather location of its
selected OpenAQ station, or a manual weather location) is served by three sources
that run in parallel on their own worker threads:

| Tier | Source | Data | Poll | Station id |
| --- | --- | --- | --- | --- |
| 1 | `openaq` | measured µg/m³ | existing jobs | `openaq:<location>` |
| 2 | `waqi` | nearest station, US EPA AQI converted to µg/m³ | hourly | `waqi:<idx>` |
| 3 | `open-meteo-aq` | modeled CAMS µg/m³, every coordinate | 6 h, 3-day overlap | `open-meteo-aq:<grid hash>` |

All rows are ordinary `MeasurementEvent` v1 envelopes on `air_quality_raw`. WAQI and
modeled stations reach the catalog as `grid_station_metadata` records and are mapped
(`station_weather`) to the city's weather location, so the three sources of a city
share one `location_id`. A WAQI station nearest to two city points stays linked to
the first.

**Fusion.** For each hour the city series takes the usable value of the first tier
that has one; values are never averaged across sources (`database/fusion.py`). The
fused series is available as:

- API: `GET /api/v1/cities/{location_id}/history?scope=live&start=…&end=…` (rows carry
  `source` and `source_station_id`; `source_hours` counts the hours per tier). Station
  rows from `/api/v1/stations` now include `source` and `weather_location_id`.
- Training: `python -m ml.features … --pm25-source fused` builds one series per city
  (`fused:<grid hash>`) mapped to the city's weather. `--pm25-source openaq` (or any
  single source) trains on that source only; the default keeps every station.

**Which source serves each city.** `python -m collectors coverage-cascade
[--stale-hours 3] [--details] [--output file.json]` reads collector state only and
lists, per city, the first tier whose newest hour ended within `--stale-hours`:
cities served by OpenAQ, cities WAQI adds, cities Open-Meteo adds, and uncovered
cities.

### WAQI (tier 2)

- Free token from <https://aqicn.org/data-platform/token/> in `WAQI_TOKEN`. It is sent
  as the `token` query parameter and never stored with captured responses. `run
  --source all` skips WAQI with a warning when the token is unset.
- `feed/geo:<lat>;<lon>/` returns the nearest station. Readings farther than
  `max_distance_km` (default 25) or without `iaqi.pm25` stage nothing; the job
  progress records why (`status`).
- `iaqi.pm25.v` is an AQI sub-index. It is converted with the EPA PM2.5 breakpoints
  (0–50 → 0–12.0 µg/m³ … 401–500 → 350.5–500.4); above 500 the value is null. The raw
  AQI stays in `provider_payload.aqi`.
- `data.time.iso` (local time with offset) is treated as the end of an hourly
  average. Some networks (AirNow, Thai PCD) stamp the newest reading with the end of
  the hour still running, up to an hour after collection: that period is capped at
  the last completed hour and marked `provider_payload.time_clamped`. A stamp more
  than 65 minutes ahead is skipped with the status `station clock … h ahead`
  instead of failing the job. Only the PM2.5 part of the feed enters the revision hash, so other
  pollutants and forecasts do not create revisions.
- The feed has only the current hour: a missed poll leaves a WAQI gap, which the
  fusion fills from tier 3. `poll_seconds` must stay ≤ 3600.

### Open-Meteo Air Quality (tier 3)

- `air-quality-api.open-meteo.com`, no key. It is model output (CAMS, ~40 km global),
  not a measurement: it is always available but misses local spikes, and past hours
  can be revised by newer model runs (same `event_id`, new `revision_hash`).
- One modeled station per weather grid point, sensor `<hash>:pm2_5:<domain>`. Only
  hours that have ended are kept (`forecast_days=1`, later hours dropped).
- `air_quality:<location>` jobs poll every `poll_seconds` (default 6 h) with
  `past_days` (default 3). After downtime the window widens up to 92 days, so hours are
  refilled. `backfill-air-quality [--start --end]` queues archive jobs (≤ 31 days per
  turn) for longer history.
- Shares the open-meteo request budget and worker queue with weather.

### Configuration

`waqi`: `enabled`, `poll_seconds` (≤ 3600), `worker_count`, `max_distance_km`.
`air_quality`: `enabled`, `domain` (`cams_global`, `cams_europe`, `auto`),
`poll_seconds`, `past_days` (1..92, longer than the poll), `worker_count`,
`daily_request_budget`. Both require `weather.enabled` because they hang off the
weather grid.

### Probe of the modeled source

`python -m collectors probe-air-quality` is read-only (direct HTTP, nothing captured)
and reports modeled completeness per point and, unless `--no-compare`, agreement with
the OpenAQ station of the same cell (bias, MAE, Pearson r; pass at r ≥ 0.6 and
|relative bias| ≤ 30 % over ≥ 72 shared hours).

```sh
python -m collectors probe-air-quality --limit 100 --hours 168 --output data/coverage/aq.json
python -m collectors probe-air-quality --cities config/cities.example.json --no-compare
```

On 2026-12-18 a 72-hour probe of the ten cities in `config/cities.example.json`
returned 100 % of hours for every city.

## Reliability

Captured successful response bodies precede parsing/staging. Outbox identity is
request/row based. Kafka ACK precedes marking published, so a crash can cause
duplicate delivery; downstream writes must be idempotent.

Jobs use leases, heartbeats, owner checks and trigger generations. Progress commits
per page/window only after staging completes. A trigger during execution schedules
another pass. Empty completed queries do not prove complete source coverage.

Shared configured budgets currently cap OpenAQ at 60/minute and 2,000/hour, and
weather at 5,000/hour and 10,000/day. These are code settings, not a guarantee of
current provider entitlement. Verify provider/account terms before deployment.
More workers do not increase the shared budget.

429/reset signals defer requests; transient errors retry with backoff. 404/410
remain visible source errors and retry later. Preserve backlog age and source
freshness separately from scheduler success.

## Re-derivation and historical maintenance

`collectors.regenerate` can rerun the fixed adapter over captured responses into
a new output file, without publishing:

```sh
mkdir -p data/outputs/real
.venv/bin/python -m collectors.regenerate --output data/outputs/real/regenerated.jsonl --pollutant pm25 --limit-responses 100
```

Use a fresh output path. Its report records counts and SHA-256. Re-derived ingestion
timestamps use capture time when the original staging timestamp is unavailable;
retain that provenance limitation.

`--repair-outbox` is a separate mutating maintenance mode for stale unpublished
rows. It requires stopping writers, a verified backup, a dry run and an explicit
maintenance decision. It is not a normal setup step. Historical repair results
are in [data quality](data-quality.md#historical-verification--2026-11-25).

## Frozen multisource snapshots — P1.3/P1.4

`collectors.snapshot` works with the Python standard library and never contacts
MongoDB, Kafka or the source APIs. It freezes an already selected input export,
catalog, station-weather mappings and explicit metadata. The
[snapshot v1 contract](data-contracts.md#frozen-snapshot-v1--p13p14-contract)
defines fields, ordering, content ID and integrity checks.

This runnable example uses **synthetic contract fixtures**, not real history:

```sh
python3 -m collectors.snapshot export \
  --outbox-jsonl tests/fixtures/snapshot/outbox.jsonl \
  --namespace synthetic-fixture \
  --catalog tests/fixtures/snapshot/catalog.json \
  --mappings tests/fixtures/snapshot/station-weather.json \
  --metadata tests/fixtures/snapshot/metadata.json \
  --output data/outputs/snapshots/synthetic-v1
python3 -m collectors.snapshot verify data/outputs/snapshots/synthetic-v1
```

Export prints the manifest with its `snapshot_id`. Retain that trusted ID outside
the snapshot and pass `--expected-snapshot-id ID` to `verify` to detect replacement
of the entire snapshot/manifest. Every export needs a new destination; existing
directories, including empty directories, are rejected. Validation failures exit
2 and do not publish a manifest. A hard interruption can leave an incomplete
directory; import requires the final manifest and verifies all files.

The outbox input is plain JSONL objects containing at least `_id`, `topic`, `key`
and `envelope`, optionally `broker` with topic/partition/offset. BSON Extended JSON
wrappers are not accepted for these fields. First freeze the selected database
export with writers stopped or an equivalent database snapshot; this tool does
not claim a live Mongo cursor is immutable. It uses the publisher's existing
canonical JSON serialization, preserving envelope content and original times.
Known broker coordinates are retained; cluster identity is optional through
`--kafka-cluster`. Unrecorded coordinates and unknown cluster identity stay null.
The namespace must identify the durable frozen input, not the output directory.

For previously captured **envelope bytes**, pass `--records PATH` instead. Each
line must have the snapshot-v1 row shape, including canonical base64 payload/key,
checksum and capture reference. Input record numbers are validated then assigned
in canonical order on export. `captured_at` can be null when unknown. A raw HTTP
response body is not an envelope: adapter regeneration is a separate, explicitly
labeled operation and must not be described as unchanged broker bytes.

Both domains and complete selected catalog/mapping context are required. Source
hashes are checked without repair; genuine null/negative/flagged values are
retained. Identical duplicate durable records collapse, conflicts fail, and
distinct deliveries retain their provenance. Default bound is 100,000 input
records, including duplicates; `--max-records N` changes it explicitly. Overflow
fails without truncation. This local tool holds bounded inputs in memory and is
not the distributed HDFS archive exporter planned in P3.

The manifest reports weather fetch basis, retrospective valid times and unknown
issue times. Catalog cadence can remain unknown; these tools neither infer full
coverage nor decide forecasting feasibility. Rules-v1 and wrapper-v1 remain
unchanged; do not pass the new `records.jsonl` directly to the legacy PM2.5 builder.

## Bounded collection profile (P1.1)

Copy `config/collectors-bounded.example.json` and replace its example IDs and dates.
Set `start` and `end` on UTC hour boundaries. The history width must fit within
`openaq.history_days` from the collector settings. Each entry names one OpenAQ
station and at least one of its sensors, using IDs such as `openaq:7`. Duplicate
station and sensor IDs are rejected before opening storage.

On the VM, run the following with `OPENAQ_API_KEY`, the collector database and
weather settings configured:

```sh
.venv/bin/python -m collectors collect-bounded --profile path/to/profile.json
```

The command fetches the named stations directly. It collects only selected PM2.5
sensors at confirmed stationary sites, with supported mass units and one-hour
periods fully inside the requested window. Rejected rows retain the original
payload and a reason. Nulls, negative readings and source flags still reach the
existing quality stage. Station metadata retains the provider's full catalog
payload. Global discovery and the global scheduler keep their existing behavior.

The command stages catalog entries and data into the collector outbox. A bounded
OpenAQ cursor advances after all pages in each time window have been staged.
Re-running the same station, sensor and history selection resumes from the
completed window. Use the existing `publish` command when ready to send staged
entries to Kafka. For an isolated rehearsal, set a separate
`MONGO_COLLECTOR_DATABASE` before collection and publication.

The JSON report lists selected sensors, exclusions, and backlogged station,
sensor or weather work. Row and window counts describe the current invocation.
Exit code 1 with `status: partial` indicates an excluded or backlogged part of the
profile. A completed request can return zero records, so use the actual periods
for coverage. Weather uses the configured Open-Meteo past and forecast days at
the selected stations' coordinate grids. Shared grids are fetched once per run.
The report records fetch time and how many weather hours overlap the requested
PM2.5 window. Weather coverage for the full PM2.5 window is assessed separately.

## Snapshot coverage report (P1.2)

After exporting a snapshot, run the report with the trusted ID printed by the
export. The command verifies the original files and writes JSON to standard output.

```sh
python3 -m collectors.snapshot coverage data/outputs/snapshots/synthetic-v1 \
  --expected-snapshot-id b09229e5813bf628cd55ec2036a9cf2d986ac5cda453756bf73217bfab835055
```

- **PM2.5** reports actual reporting periods, observed hours, usable hours and
  missing intervals per sensor. The latest revision determines whether a received
  hour is usable. The denominator uses sensors with a known one-hour cadence and
  full hours within their catalog activity bounds. Unknown or unsupported cadence
  leaves the denominator `null`. Missing interval ends are exclusive.
- **Weather** counts distinct hours per station, location and model. At the end of
  each valid hour, the latest vintage with `available_at` by that cutoff supplies
  the available values. The report counts hours fetched after the cutoff separately
  and shows how many usable PM2.5 hours overlap available weather. Variable counts
  measure non-null source values. Model feature validation happens in P7.
- **Station history** shows first and last usable PM2.5 hours, elapsed span, and
  the number of usable hours. The span may contain gaps. Use these fields for
  planning chronological splits, then verify the splits on genuine history.

The synthetic fixture produces one usable PM2.5 hour with an unknown denominator.
It has one weather hour fetched after the corresponding cutoff. Two runs on the
same snapshot produced byte-identical JSON.

## Real-data acceptance

Freeze both domains, catalog/cadence and mapping versions using
[data contracts](data-contracts.md). Before HDFS exists, export captured/outbox
envelopes using the tooling above; later export from a committed archive cutoff.
Do not backdate historical weather availability or assume that a 90-day setting
yielded 90 usable days.

## Verification

P1.1 local verification on 2026-12-18 covered the exact request selection,
station and sensor eligibility, shared weather mappings, and retries from the
last completed history window. The focused collector and contract suite passed
41 tests. The full suite with collector, API and deploy extras passed 621 tests
with 35 skips. Strict replay passed with the standard library. The P1.1 tests
used scripted provider responses and in-memory collector storage. VM deployment,
actual source coverage, and publication to Kafka remain to be verified.

P1.2 local coverage, snapshot and shared cadence tests passed 47 cases on
2026-12-18. The full suite with collector, API and deploy extras passed 630 tests
with 35 skips. Validation used synthetic snapshots. Real counts and chronological
split feasibility still depend on the VM run and frozen real-source history.

Run unit/contract tests with `.venv/bin/python -m unittest discover -s tests -v`.
Many tests use fakes; existing environment toggles do not establish real-service
coverage. P3 introduces an explicit integration harness, and P8 requires actual
recovery evidence.

## Source feasibility and historical evidence

This document preserves prior observations without treating them as current
availability guarantees. P1 must produce a new bounded PM2.5/weather coverage and
forecast-feasibility report.

### Historical source verification — 2026-10-20

The earlier deployment verified OpenAQ authentication/global endpoints and
Open-Meteo requests. A two-page bounded discovery pass stored 43 parameters,
1,000 stations, 2,809 sensors and 388 source locality labels. It was a partial
global scan. A later checkpoint recorded more than 8,000 stations, 34,000 sensors
and 400 detailed observations; those counts are historical, not present state.

OpenAQ locality is optional and not a verified administrative city. Missing
locality did not exclude stations. Latest snapshots were distinct from detailed
period measurements.

Weather was verified for a Hanoi point and station-derived coordinate mappings
using `gfs_seamless`. An earlier migration retained 192 weather deliveries and
their provenance. These counts do not establish continuous historical weather.

### Historical processing verification — 2026-10-25

Earlier documentation records synthetic tests against real MongoDB/Kafka/Spark
for the collector → Kafka → Spark → serving boundary, duplicate/revision behavior,
rejection retention and same-checkpoint restart.

This is historical manual/integration evidence, not proof that the current unit
suite automatically exercises real services. It does not verify HDFS, Kubernetes,
hourly speed products or a complete source history.

### Required P1 feasibility report

For every selected station/sensor and mapped weather location, record:

- Source IDs, stationary eligibility, coordinates and mapping/model version.
- Actual first/last observed periods, cadence, supported units and source flags.
- Expected/received/usable hours, longest gaps and unknown-denominator reasons.
- Distinct observations versus revisions/duplicate deliveries.
- Weather variables, valid-time coverage and earliest recorded availability.
- Requested versus actually acquired history, API backlog and failure reasons.
- Train/validation/test feasibility for 1–24-hour targets.
- Snapshot/catalog hashes and licensing/attribution metadata from the sources.

`openaq.station_ids` in `config/collectors.json` limits collection to listed stations; an
empty list follows one station per city worldwide. Since 21 December it lists 50 stations in
and near Vietnam. Their weather, modelled and WAQI jobs follow; other jobs are disabled and
their history is kept. The hourly latest-value scan stays global, and the API uses it
(`source_latest`) for the map reading of every other OpenAQ station when it is newer than
the station's last hourly measurement. Its whole-hour values are also kept as hourly history
(`scanned_hours`), so those stations keep a PM2.5 chart but get no new weather or forecasts.

Start with 20–50 stations and a 30-day target, but let measured coverage determine
the usable sample. More collected rows can mean more pollutants or revisions,
not more useful PM2.5 history.

### Availability constraints

A configured 90-day history horizon is not evidence of 90 usable days. Current
weather polling is not a complete historical archive ingestion system.
Retrospective weather cannot be treated as known at historical forecast origins.

Verify current provider terms, quota and historical-access capabilities for the
chosen account before acquisition. Existing configured budgets are internal limits,
not promises from providers.

### Go/no-go decisions

P1 passes only with a reproducible both-domain snapshot and explicit coverage/
availability limits. Forecast feasibility can remain blocked while other phases
continue, but P7 cannot pass without a valid real-history evaluation.

If source coverage is inadequate, narrow station scope, extend collection time or
add a separately documented legitimate historical source. Do not fill the deficit
with synthetic rows or relabel a retrospective experiment as causal.

### Historical quality remediation

The 2026-11-25 OpenAQ flag-adapter fix, re-derivation and outbox repair are recorded in
[data quality: historical verification](data-quality.md#historical-verification--2026-11-25).
