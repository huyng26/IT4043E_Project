# MongoDB storage contracts

**Implemented:** serving schema v2, experiment quality schema v1 and product schema v1
(batch generations, products and dependency state).
**Target:** predictions and other P7+ collections. `database.MongoDB` is the existing persistence boundary; it owns
connections, validators/indexes and guarded writes, not polling or scheduling.

## Database roles

| Role | Default | Writer |
| --- | --- | --- |
| Collector control | `urban_air_quality_collector` | Collectors |
| Live serving | `urban_air_quality` | Live Spark |
| Experiment | `urban_air_quality_quality` | Isolated quality job |

Names must remain distinct. Experiment initialization rejects configured/default
live names and databases containing live marker collections. The target API reads
serving/report state, not collector recovery records.

Use regular collections and deterministic keys. BSON UTC dates have millisecond
precision; exact revision ordering also retains a fixed-width microsecond ISO
representation. Do not silently change ordering during migration.

## Implemented catalog

| Collection | Identity and purpose |
| --- | --- |
| `parameters` | Source-qualified OpenAQ parameter ID; original unit/metadata |
| `cities` | Source/country/normalized-locality hash; optional administrative ID |
| `stations` | Source-qualified location ID; coordinates, mobility, timezone, provider/license metadata |
| `sensors` | Source-qualified sensor ID; station/parameter references and source payload |
| `weather_locations` | Requested-coordinate hash; precision and coordinates |
| `station_weather` | Station ID referencing one reusable weather location |

City documents represent source locality labels, not verified municipalities.
Missing locality remains null. Global inventory retains mobile/unsupported sources;
weather enrichment requires valid stationary coordinates.

Indexes support country/locality/station/parameter queries, source uniqueness,
GeoJSON proximity and station-weather mapping. Observations are referenced, not
embedded as unbounded station arrays.

## Implemented air-quality facts

| Collection | Identity | Behavior |
| --- | --- | --- |
| `measurement_revisions` | Event ID + revision hash | Immutable source content revisions |
| `measurements` | Event ID | Winning revision for one observation period |
| `latest_measurements` | Source-qualified sensor ID | Latest detailed period, with corrections |
| `source_latest` | Source-qualified sensor ID | Instant source snapshot, reporting period unknown |

Measurements include schema v2, event/revision IDs, source/station/sensor/parameter,
period bounds, original value/unit, canonical PM2.5/flags, collected/ingested times,
revision order, provider payload/source flags and raw-response reference.

Write order is revision → current → latest. Guarded updates reject older revisions.
An identifiable null/negative correction can replace a usable value. A correction
to an older hour cannot displace a later period in latest. Structural/hash failure
goes to rejection; it does not update observation state.

There is no transaction across these projections. Spark retry repairs partial
writes. Original repeated deliveries remain traceable in raw capture/outbox and,
in the target, HDFS.

History uses station/parameter/end-time/ID and sensor/end-time/ID indexes, bounded
1–1,000 limits and cursors; a query window is at most 90 days. Latest detailed
facts and source latest snapshots have separate accessors.

## Implemented weather

`weather_vintages` uses `vintage_id` and retains location/model/valid time,
`available_at`, nullable issue time, original hourly values/units and response
lineage. Its location/model/valid-time/descending-availability index supports
`get_weather(..., available_before=origin)`.

Several vintages can exist for a valid hour. Never overwrite historical fetch
availability or return a later vintage as a historical feature.

## Implemented control and rejection state

| Collection | Purpose |
| --- | --- |
| `raw_responses` | Response bytes/text, safe headers, request/capture context and staging completion |
| `collector_outbox` | Request/row identity, envelope, topic/key and ACK coordinates |
| `collector_jobs` | Durable schedule, checkpoints, leases and trigger generation |
| `api_budgets` | Shared hashed-key request reservations and deferrals |
| `collector_latest` | Scheduling cache with pending-dispatch recovery |
| `control` | Schema/catalog/query progress in the relevant database |
| `stream_rejections` | Serving-side invalid Kafka records keyed by coordinates |

Completed scheduling/query windows do not establish source coverage. The collector
latest cache is separate from serving `source_latest`.

## Implemented experiment quality v1

| Collection | Identity/semantics |
| --- | --- |
| `quality_decisions` | One terminal decision per run/delivery/rule; canonical decision JSON plus query fields |
| `quality_receipts` | One Kafka receipt per coordinates/rule in the current job scope |
| `quality_rejections` | Invalid wrappers/wrong topics/conflicting redeliveries, with raw bytes |

Canonical decision JSON preserves values that BSON cannot directly represent.
A malformed inner payload is a quarantine decision, not a wrapper rejection.
Repeated publication adds receipts without changing the terminal decision.
Target cluster/dataset scoping must prevent coordinate collisions across topic
recreation or independent environments.

## Implemented product collections — schema v1 (P5)

`database/products.py` creates these, with strict validators, in the live serving or the
experiment database, and records `product_schema` (version and scope) in `control`. A
database of the other scope is refused. Serving v2 and quality v1 are unchanged.

| Collection | Identity | State |
| --- | --- | --- |
| `batch_generations` | Generation ID | Frozen input manifest and its hash, `building`/`validated`/`failed`, owner token, attempts, counts, transport counts |
| `active_generations` | `scope\|run\|rule` | Compare-and-swap pointer (generation ID and revision) with the manifest minus its file list |
| `promoted_rules` | `scope\|run` | Rule version that is served |
| `batch_hourly_views` | Generation + key | Immutable PM2.5 station-hour, including explicit nulls; content hash |
| `batch_weather_views` | Generation + key | Immutable weather row with all vintages, newest first; content hash |
| `quality_summaries` | Generation + domain + hour | Delivery/repair/flag/quarantine counts and expected sensor-hours |
| `key_dependencies` | Scope + run + key | `input_version`, `pending`, `dirty`, highest offset per topic/epoch/partition, context versions, and the embedded speed product per rule version |
| `speed_frontiers` | `scope\|run` | Applied offset prefix per topic/epoch/partition |

Nothing writes the last two until P4. Earlier proposals of `input_changes`,
`speed_hourly_views` and `speed_weather_views` are replaced by `key_dependencies`: one
document makes conditional publication atomic. Vintage times are fixed-width UTC text
with microseconds, because BSON dates hold only milliseconds. Names taken from input
(variables, flags) are stored as values, never as field names. Generations are kept;
there is no deletion policy yet.

## Target product collections — P7 and later

Names below are proposed and require validators, index tests and migrations.

| Collection | Proposed unique key | Required state |
| --- | --- | --- |
| `experiment_runs` | Run ID | Comparison/mode/snapshot/rules/config, immutable |
| `models` | Model version | Artifact reference, split/feature lineage and metrics |
| `predictions` | Scope/run/station/origin/horizon/model | Prediction, input cutoff and quality status |
| `graph_results` | Graph version + entity ID | Optional P9 output |

Every product has its own schema version. Do not simply change the source schema
v2 marker because derived products were added. Exact compound indexes follow
bounded API access patterns, with scope/run/rule leading where appropriate.

Single-document atomic updates and immutable artifacts are available without
assuming a MongoDB replica-set transaction capability. The change-journal,
publication and read-fencing protocol is specified in
[batch/serving](batch-serving.md); implement it explicitly rather than assuming
fact and version writes are atomic.

## Migration and retention

Current validators use moderate validation to retain older documents while
validating new writes. `collectors migrate` queues legacy envelopes/catalog
through Kafka; `recover` restages captured responses. Neither is a reason to
delete old source data.

There is currently no raw/fact TTL deletion policy. Target retention must protect
archives, retained generations, experiments and model reproducibility. Never add
a TTL to correctness state without a tested recovery/rebuild path.

Version upgrades need representative fixtures, repeatable migration, rollback
limits and old-reader behavior. Existing serving/experiment namespaces remain
separate during migration.
