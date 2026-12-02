# API and dashboard design

**Status: target P6/P7.** `api/quality.py` and the quality dashboard directory are
placeholders; no FastAPI product service or React application currently exists.

## API scope and common response

All product endpoints use `/api/v1`. Queries declare `scope=live|experiment`.
Experiment queries require `run_id`; the server resolves immutable mode,
comparison ID, rules and snapshot from run metadata. Never default an experiment
query to the live database.

Common metadata includes scope/run/mode, rule version, response schema,
event-time range, generated-at time, source age, processing lag, data status and
execution provenance. Product rows identify speed or batch, dependency version,
and generation/cutoff where applicable.

For PM2.5, source age refers to the observation period end. For weather, expose
fetch age separately from valid time and forecast lead time; a future valid time
must not produce a misleading negative freshness age. Processing lag measures
transport/processing delay, not either source's age.

Statuses distinguish ready, empty, stale, recomputing, unavailable and failed.
Return null with a reason for unknown coverage; zero means measured zero.
Use the serving resolver, not arbitrary latest rows from multiple collections.

## Proposed route contract

| Route | Purpose | Key parameters/result |
| --- | --- | --- |
| `GET /health/live` | Process health | No external dependency claim |
| `GET /health/ready` | Required dependency/state readiness | Degraded/unavailable reasons, sanitized |
| `GET /api/v1/stations` | Bounded eligible catalog | Country/station filters, cursor |
| `GET /api/v1/stations/{id}/latest` | Latest detailed/product status | Distinguish latest observation from latest usable |
| `GET /api/v1/stations/{id}/history` | Reconciled hourly history | UTC start/end, cursor, per-row provenance |
| `GET /api/v1/weather` | Weather variables/vintages | Location/model/valid window/availability cutoff |
| `GET /api/v1/quality/summary` | Quality and coverage counts | Run/window/domain/rule scope |
| `GET /api/v1/quality/records` | Bounded repair/quarantine examples | Reason/domain cursor; sanitized payload excerpt |
| `GET /api/v1/comparisons/{id}` | Matched normal/noisy report | Pair metadata, metrics and assessability |
| `GET /api/v1/forecasts` | Versioned predictions | Station/origin/horizon/model |
| `GET /api/v1/models/{id}/metrics` | Model and persistence evidence | Split, sample counts, per-horizon errors |

Names are agreed interface targets, not runnable endpoints. Generate an OpenAPI
schema when implemented and keep example responses in contract fixtures.

History windows are at most 90 days per request, page size 1–1,000, with stable
cursor ordering. Validate aware timestamps, start < end, allowed horizons and run
ownership. Cursor metadata binds scope, filters and generation/version context;
reject mismatched cursors. Do not return unbounded raw payloads or stack traces.

Use 400/422 for invalid input, 404 for unknown resources, 409 for incompatible
comparison/version context and 503 for unavailable dependencies. A valid window
with no observations returns an explicit empty result, not an internal error.

## Quality counts

Accepted/quarantined are terminal decision categories. Repairs, source flags,
warnings, duplicates and superseded revisions overlap; do not present them as
mutually exclusive slices of one pie chart.

Separate delivery counts, receipt counts, distinct events, revisions and usable
sensor-hours. Include per-variable weather counts and known/unknown expected
denominators. Label baseline-observation-only coverage as limited.

The product API reads prepared evaluation reports through a separate report
repository. Runtime processors cannot access the evaluator's labels. The UI can
display curated original-versus-mutated examples for a controlled experiment,
but must not feed those answers back to cleaning or feature jobs.

## Monitoring view

Show station selection/map, hourly PM2.5, coverage, source age, processing lag and
quality warnings. Keep missing segments visible instead of connecting them into
an apparently continuous series. High readings with statistical warnings remain
visible unless a deterministic usability rule excludes them.

A latest source snapshot must be labeled separately from period-based detailed
measurements. City/locality labels are not verified administrative boundaries.
Do not introduce AQI color categories in this release.

## Comparison view

Display one snapshot and its two runs side by side:

- Normal processed reference.
- Noisy candidate input where a raw numeric value is representable.
- Noisy processed output.
- Optional normal raw context, clearly separated from reference truth.

Align station/time/variable/rule contexts. Mark malformed and omitted values,
repairs, warnings, quarantines and coverage losses. Show selected versus effective
corruption fraction and natural defects separately.

Provide metric drill-down and an example of a correction changing a previously
visible value to null. Show provisional-to-batch transitions and recomputing
states, without requiring users to understand Kafka offsets.

## Forecast view

Show origin, 1–24-hour horizon, prediction, model version, input freshness and
available quality indicators. Plot observed reference targets only when they have
actually arrived. Show persistence and chronological error metrics with counts.
Do not fabricate confidence intervals; add them only after a validated method.

If no model/history is available, explain the missing prerequisite. A fixture
prediction must be explicitly labeled demo data and cannot satisfy P7.

## UI and test acceptance

Implement accessible labels, loading/empty/error states, keyboard navigation,
timezone display with UTC contract underneath, and responsive comparison charts.
Cancel stale requests when switching run/station to avoid mixing responses.

Contract tests cover scope isolation, bounded queries, null/status semantics,
pagination stability and unavailable dependencies. Browser tests cover a normal/
noisy comparison, repair example, missing hour, null correction, batch takeover and
forecast unavailability/availability. UI screenshots must come from actual seeded
flows, not substitute for integration evidence.
