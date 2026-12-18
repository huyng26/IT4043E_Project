# API and dashboard design

**Status: P6 code implemented and tested on synthetic data; P6 gate open.**
`api/` is the FastAPI service and `dashboard/` the React application. Product reads
use the P5 resolver (`database/serving.py`), and the Forecast tab reads the P7
forecasts and model metrics endpoints. Integrated checks on real Kubernetes data
are still part of the P6 acceptance gate.

## Run it

Demo mode (synthetic, labeled on every product response and page, never the default):

```sh
python3 -m venv .venv && .venv/bin/python -m pip install -e ".[api]"
API_DEMO_MODE=1 .venv/bin/uvicorn api.main:app --port 8000
cd dashboard && npm ci && npm run dev        # in a second terminal; http://localhost:5173
```

The page's "Next step" button walks through one hour: 40 µg/m³ provisional, then
recomputing, then null from a new batch. Other demo stations show gaps and a kept
spike, stale, empty and error states. Both experiment runs come from the real P2
code applied to a synthetic snapshot. Anyone who can reach a demo API can press that
button (`POST /api/v1/demo/advance`); the route does not exist outside demo mode.

Real mode settings:

| Variable | Meaning |
| --- | --- |
| `MONGO_URI`, `MONGO_DATABASE` | Live serving database |
| `QUALITY_MONGO_DATABASE` | Experiment database; must differ from live and collector. Unset: experiment scope is 503 and readiness is at best `degraded` |
| `QUALITY_REPORT_DIR` | Directory of prepared comparison reports. Unset: comparison routes are 503 |

Images, built from the repository root:

```sh
docker build -f api/Dockerfile -t urban-air-quality-api:local .
docker build -t urban-air-quality-dashboard:local dashboard
```

The dashboard image runs as UID 101 on 8080, needs a writable `/tmp`, and proxies
`/api/` to `http://api:8000`; nginx will not start until the name `api` resolves.

Prepare a comparison report offline, as the evaluator, from a processed P2 run:

```sh
python -m api.report_builder --run-dir data/outputs/p2/<run> --output-dir <QUALITY_REPORT_DIR>
```

A plain copy of P2's `evaluation.json` named `<comparison id>.json` also works,
without charts or examples. The service has no login: use it on a trusted network.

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

## Route contract

| Route | Purpose | Key parameters/result |
| --- | --- | --- |
| `GET /health/live` | Process health | No external dependency claim |
| `GET /health/ready` | Required dependency/state readiness | Degraded/unavailable reasons, sanitized |
| `GET /api/v1/stations` | Bounded eligible catalog | Country, station name, city or exact station ID, cursor |
| `GET /api/v1/stations/{id}/latest` | Latest detailed/product status | Distinguish latest observation from latest usable |
| `GET /api/v1/stations/{id}/history` | Reconciled hourly history | UTC start/end, cursor, per-row provenance |
| `GET /api/v1/cities/{location_id}/history` | One PM2.5 series per city grid point | UTC start/end (≤ 90 days, no cursor); per hour the first usable source of openaq > waqi > open-meteo-aq, with `source`, `source_station_id`, `members`, `source_hours` |
| `GET /api/v1/weather` | Weather variables/vintages | Location/model/valid window/availability cutoff |
| `GET /api/v1/quality/summary` | Quality and coverage counts | Run/window/domain/rule scope |
| `GET /api/v1/quality/records` | Bounded repair/quarantine examples | Reason/domain cursor; sanitized payload excerpt |
| `GET /api/v1/comparisons/{id}` | Matched normal/noisy report | Pair metadata, metrics and assessability |
| `GET /api/v1/comparisons` | Available comparison reports | Bounded list; added for the dashboard's selector |
| `GET /api/v1/forecasts` | Versioned predictions | Station/origin/horizon/model |
| `GET /api/v1/models/{id}/metrics` | Model and persistence evidence | Split, sample counts, per-horizon errors |

`tests/fixtures/api/` holds the OpenAPI schema and example responses; regenerate
them with `python -m api.fixtures` after a deliberate change. The running service
has `/api/v1/openapi.json` and `/api/docs`.

The live API opens one MongoDB client when the application starts and closes it
on shutdown. Demo mode uses in-memory data.
An invalid database name disables the corresponding scope and appears as a
configuration error in readiness.

A success is `{meta, data, page?}`; an error is `{error: {code, message, details}}`.
Details settled during implementation:

- Type and range errors are 422. Inconsistent values (window, scope/run, cursor)
  are 400. A cursor used after the generation changed is 409 `generation_changed`:
  restart without a cursor. A filtered records page can be short yet have a cursor.
- `source_age_seconds` counts from the PM2.5 hour's end, or from the weather fetch;
  weather rows also have `lead_time_seconds`. Processing lag is null with a reason,
  because resolver rows carry no processing time.
- Forecast and model-metric routes report `unavailable` with a reason when the
  relevant model, predictions or test metrics are missing.
- Run mode comes from `experiment_runs` if registered, else from the prepared
  report, else it is null with a reason.
- Experiment stations come only from the experiment database. Without a catalog
  there, the list is empty and the dashboard cannot pick a station.
- Eligible PM2.5 stations appear in the catalog even when weather observations
  or a weather location mapping are missing.
- Quality records omit delivery IDs, because paired delivery IDs contain the
  planned role, which is an evaluator label. Live records are stream rejections.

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

The Monitoring and Forecast station pickers include every page of the selected
data source's catalog when searching by station, city or nation. To clear a
search with the keyboard, tab to **Clear search** and press Enter. Focus returns
to the search field and the selected station stays active.

The **Station map** places markers at the latitude and longitude from the same
paginated API catalog used by the station picker. It follows the selected Live
data or Experiment run. Stations on the same coordinates share a marker that
opens a list of station names. Enter or Space activates a focused marker.

Search by station, city, country or station ID and use **Map country** to
narrow the markers. Select a marker to update the station picker and the PM2.5
and weather sections. Selecting a station outside the page's **Nation** filter
clears that filter so the chosen station stays visible in the picker.

The selected station summary shows the latest usable PM2.5 value from the same
API request as the readings below. A station with missing or invalid coordinates
stays available in the station picker. The Natural Earth land outline is bundled
with the dashboard. If it cannot load, the map still displays the station pins.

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

The Forecast tab displays the selected station's forecast origin, input data
cutoff, serving model or persistence label, and 24 hourly horizons. The SVG chart
and the keyboard-scrollable table share the same hour grid. Unpublished hours
and unavailable predictions leave gaps. Stale predictions remain visible and
get open markers and a status label. The input cutoff bounds the feature inputs;
it is not a measurement of how recently the sources reported.

The separate Model performance pane reads held-out test MAE, RMSE and sample
counts by horizon from the model metrics endpoint. Results are for the model
across stations, not for the selected station alone. MAE gets a side-by-side bar
only when the model and persistence were scored on the same test targets. A
metrics error does not hide a forecast that loaded successfully.

Missing models and predictions show the API reason. Demo predictions used by
tests are synthetic, and P7 acceptance still requires genuine history. The
forecast chart shows point predictions without an uncertainty band.

## UI and test acceptance

Implement accessible labels, loading/empty/error states, keyboard navigation,
timezone display with UTC contract underneath, and responsive comparison charts.
Cancel stale requests when switching run/station to avoid mixing responses.

Contract tests cover scope isolation, bounded queries, null/status semantics,
pagination stability and unavailable dependencies. Browser tests cover a normal/
noisy comparison, repair example, missing hour, null correction, batch takeover and
forecast unavailability/availability. UI screenshots must come from actual seeded
flows, not substitute for integration evidence.
