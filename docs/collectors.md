# Collection and source operation

**Implemented:** global OpenAQ collection and independent Open-Meteo polling.
**Target P1:** a bounded deployment profile and a reproducible multisource snapshot.
The current `scope: global` configuration does not yet implement a station cap.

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
are in [source feasibility](source-feasibility.md).

## Target bounded profile and snapshot

P1 adds validated selected station/sensor IDs, stationary eligibility, PM2.5
period/unit policy, history bounds and weather mapping selection while preserving
the global mode. Report excluded/backlogged stations and incomplete coverage.

Freeze both domains, catalog/cadence and mapping versions using
[data contracts](data-contracts.md). Before HDFS exists, export captured/outbox
envelopes; later export from a committed archive cutoff. Do not backdate historical
weather availability or assume that a 90-day setting yielded 90 usable days.

## Verification

Run unit/contract tests with `.venv/bin/python -m unittest discover -s tests -v`.
Many tests use fakes; existing environment toggles do not establish real-service
coverage. P3 introduces an explicit integration harness, and P8 requires actual
recovery evidence.
