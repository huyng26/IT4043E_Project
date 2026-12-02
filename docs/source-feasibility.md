# Source feasibility and historical evidence

This document preserves prior observations without treating them as current
availability guarantees. P1 must produce a new bounded PM2.5/weather coverage and
forecast-feasibility report.

## Historical source verification — 2026-10-20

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

## Historical processing verification — 2026-10-25

Earlier documentation records synthetic tests against real MongoDB/Kafka/Spark
for the collector → Kafka → Spark → serving boundary, duplicate/revision behavior,
rejection retention and same-checkpoint restart.

This is historical manual/integration evidence, not proof that the current unit
suite automatically exercises real services. It does not verify HDFS, Kubernetes,
hourly speed products or a complete source history.

## Historical quality remediation — 2026-11-25

An old OpenAQ flag adapter treated `hasFlags: false` as flagged. Re-derivation
after commit `5bf84c9` reportedly processed 21,477 captured pages into 548,177
envelopes, with 6,820 genuine flags. A corresponding 3,000-row sample had 234
usable PM2.5 observations instead of none.

A backed-up maintenance operation repaired 541,357 stale unpublished outbox rows.
Injector-v2 added real unit-alias eligibility. See
[quality handoff](quality-handoff.md) for historical replay/recovery measurements.

Generated files under `data/outputs/` are ignored and may not exist on another
machine. Verify presence, provenance and checksums before citing or reusing them.
A catalog/cadence denominator was still missing for the earlier sample.

## Required P1 feasibility report

For every selected station/sensor and mapped weather location, record:

- Source IDs, stationary eligibility, coordinates and mapping/model version.
- Actual first/last observed periods, cadence, supported units and source flags.
- Expected/received/usable hours, longest gaps and unknown-denominator reasons.
- Distinct observations versus revisions/duplicate deliveries.
- Weather variables, valid-time coverage and earliest recorded availability.
- Requested versus actually acquired history, API backlog and failure reasons.
- Train/validation/test feasibility for 1–24-hour targets.
- Snapshot/catalog hashes and licensing/attribution metadata from the sources.

Start with 20–50 stations and a 30-day target, but let measured coverage determine
the usable sample. More collected rows can mean more pollutants or revisions,
not more useful PM2.5 history.

## Availability constraints

A configured 90-day history horizon is not evidence of 90 usable days. Current
weather polling is not a complete historical archive ingestion system.
Retrospective weather cannot be treated as known at historical forecast origins.

Verify current provider terms, quota and historical-access capabilities for the
chosen account before acquisition. Existing configured budgets are internal limits,
not promises from providers.

## Go/no-go decisions

P1 passes only with a reproducible both-domain snapshot and explicit coverage/
availability limits. Forecast feasibility can remain blocked while other phases
continue, but P7 cannot pass without a valid real-history evaluation.

If source coverage is inadequate, narrow station scope, extend collection time or
add a separately documented legitimate historical source. Do not fill the deficit
with synthetic rows or relabel a retrospective experiment as causal.
