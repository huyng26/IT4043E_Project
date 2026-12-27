# Data contracts

**Ownership:** source semantics live in `models.py` and
`streaming/measurements.py`; pure weather source validation in
`streaming/source_contracts.py`; quality transport/decisions in
`streaming/quality/contracts.py`. This document distinguishes existing contracts
from proposed extensions. P1/P2 must implement and test the extensions before use.

## Version ledger

| Domain | Current | Target change |
| --- | --- | --- |
| Source envelope | v1 | Preserve; no silent rewrite of source IDs |
| Serving MongoDB | v2 | Add separately versioned product/generation collections |
| Quality wrapper/decision/manifest | v1 | v2 implemented locally (`streaming/quality/contracts_v2.py`); Kafka/Spark dispatch pending |
| Rules | rules-v1 | rules-v2 implemented (`streaming/quality/rules_v2.py`); rules-v1 unchanged |
| Injector | injector-v1, injector-v2 | injector-v3-multisource and injector-v4-multisource (adds `spike`/`flatline` group scenarios) implemented (`streaming/quality_paired.py`); v1/v2/v3 unchanged |
| Warnings | — | warnings-v1 (`streaming/quality/warnings.py`), advisory only |
| Frozen snapshot | Existing PM2.5 envelope JSONL | Explicit multisource snapshot format v1 |
| Product/API | Product schema v1 (P5); speed schema v1 (P4) | Initial versioned contracts in P4–P6 |

Changing one version does not automatically change the others. Pin every relevant
version in run/generation manifests.

## Source topics and identity

| Topic | Current content | Processing meaning |
| --- | --- | --- |
| `air_quality_raw` | Detailed measurement source envelopes | Period-based observations and revisions |
| `weather_raw` | Model/location/valid-time weather vintages | Modeled weather, not an observed station measurement |
| `air_quality_latest` | Fast source latest snapshots | No invented reporting period |
| `source_catalog` | Source metadata/catalog updates | Station/sensor/parameter/mapping context |

A PM2.5 observation is identified by source, source-qualified station/sensor,
pollutant and UTC period bounds. Its revision hash includes value, unit, flags and
provider payload, not ingestion timestamps. Exact hash serialization remains the
code contract; use canonical helper functions, never a second handwritten hash.

Current revision selection uses greatest `(collected_at, revision_hash)`, with
`ingested_at` as the representative tie-break. The latest detailed reading orders
by period end before revision order. Null/negative/flagged corrections can win;
usability is evaluated afterwards.

Accepted PM2.5 sources on `air_quality_raw` are, in cascade order, `openaq`
(measured), `waqi` (measured, AQI converted) and `open-meteo-aq` (modeled CAMS).
Field mapping of the two added sources:

| Envelope field | WAQI feed | Open-Meteo Air Quality |
| --- | --- | --- |
| `source` | `waqi` | `open-meteo-aq` |
| `station_id` | `waqi:<data.idx>` | `open-meteo-aq:<weather location hash>` |
| `sensor_id` | `<idx>:pm25` | `<hash>:pm2_5:<domain>` |
| `pollutant` / `unit` | `pm25` / `µg/m³` | `pm25` / `hourly_units.pm2_5` (`μg/m³`) |
| `value` | EPA inverse of `iaqi.pm25.v`; null above AQI 500 | `hourly.pm2_5` |
| `period_start/end` | `time.iso` in UTC as hour end; start = end − 1 h | `hourly.time` / +1 h; ended hours only |
| `source_flags` | `[]` | `[]` |
| `provider_payload` | `aqi`, `conversion`, `time_convention`, PM2.5 part of `data` | `data_kind`, `domain`, `location_id`, metadata, the hour's row |

WAQI and modeled stations reach the serving catalog through `source_catalog`
records of type `grid_station_metadata` (station, sensor, coordinates, linked weather
location, city labels, `is_modeled`). They write `stations`, `sensors` and the first
`station_weather` link. The fused city series (`fused:<hash>`) is derived, never
stored as source facts: see `database/fusion.py`.

Require aware timestamps and preserve these meanings:

| Field | Meaning |
| --- | --- |
| `period_start/end` | Source reporting interval, not fetch window |
| `collected_at` | Source fetch/capture time |
| `ingested_at` | Internal envelope ingestion time |
| `valid_time` | Weather time being described |
| `available_at` | Actual weather fetch availability |
| `issue_time` | Provider issue time if known; otherwise null |
| Kafka coordinates | Transport position, not observation identity |

Current detailed chronology requires period start < period end ≤ collected time
≤ ingested time. Preserve raw provider payload/reference alongside normalized
values. Unsupported periods/pollutants can be retained without entering PM2.5 means.

Weather event identity includes source, location, model and valid time; revision
identity includes values/units/provider content. Vintage identity also preserves
availability. Use `available_before=forecast_origin` for causal feature selection.
Never turn a retrospective fetch into a historic forecast vintage.

## Frozen snapshot v1 — P1.3/P1.4 contract

Implementation owner: the `collectors/snapshot.py` feature branch. This format
is independent of wrapper v1/v2; the legacy replay builder continues to consume
plain PM2.5 envelopes. Snapshot tooling does not add weather quality processing.

Store immutable files and a small manifest:

```text
snapshot/
  manifest.json
  records.jsonl
  catalog.json
  station-weather.json
```

Each records.jsonl row contains:

| Field | Requirement |
| --- | --- |
| `schema_version` | 1, for the snapshot row format |
| `record_number` | Stable zero-based line index |
| `original_topic` | `air_quality_raw` or `weather_raw` for the paired experiment |
| `key_base64` | Exact source key bytes or null |
| `payload_base64`, `payload_sha256` | Exact envelope bytes and checksum |
| `source_ref` | Capture/outbox ID and/or Kafka cluster/topic/partition/offset |
| `captured_at` | Known provenance timestamp; never fabricated |

The manifest records byte-level file hashes, source cutoff/window, record counts
per topic, schema/code versions, catalog/mapping hashes, stationary/cadence policy,
availability limitations and selection criteria. Define canonical row ordering:
topic then canonical JSON of the durable source reference; preserve this order
in record numbers. Canonical JSON means `models.canonical_json` encoded as UTF-8,
with one LF after each row and each context/manifest file.
A snapshot ID is derived from its content manifest excluding the ID itself.
Hash records.jsonl bytes separately to avoid circular hashing.

Catalog contains expected sensor activity/cadence when known. Missing cadence
means unknown coverage, not one expected observation inferred from successful data.
Catalog and station-weather context are frozen in their separate files. Source
latest snapshots remain in the original archive but are not substituted for
detailed period observations in the paired experiment.

Existing plain-envelope PM2.5 JSONL stays supported by the legacy builder.
Conversion to multisource format is explicit and records its origin; the old
builder must not silently interpret a new row as a source envelope.

### Snapshot serialization and validation

The row has exactly the fields listed above. Base64 uses the canonical padded
standard alphabet. `source_ref` has exactly `kind`, `namespace`, `id`, `index`
and `kafka`. `kind` is `outbox` or `capture`; namespace and ID are nonempty
strings identifying a frozen source export. Capture index is a zero-based
envelope index within the capture; outbox index is null. Kafka is null when
unrecorded, otherwise exactly `{cluster, topic, partition, offset}`; cluster can
be null when unknown, partition/offset are nonnegative integers and topic must
match `original_topic`. No zero coordinates are invented for unpublished rows.
`captured_at` is the known source-fetch timestamp, or null if unavailable; keep
the original text and UTC precision. Outbox export uses envelope `collected_at`.

An outbox object is serialized with the same canonical serializer as
`streaming.kafka.KafkaManager`; this recreates publisher input, not a claim that
the broker bytes were read. Capture input must already contain exact envelope
bytes. Raw HTTP response bodies require explicit adapter regeneration and cannot
be passed off as unchanged source envelopes. Export never calls source APIs,
re-derives envelopes, fills identity hashes, or repairs source content. Baseline
snapshot export requires valid source-v1 envelopes with matching existing
identity/revision/vintage hashes. Null, negative and source-flagged values remain
representable. Malformed raw bytes belong to the future raw archive, not this
validated baseline format. Export requires both topics; it does not filter inputs
or silently drop unsupported topics/pollutants.

Catalog uses the existing coverage schema v1 (`sensors` with station/sensor IDs,
expected period seconds, active-from/to). Every included PM2.5 sensor must be in
it. Cadence can be null; it must never be inferred from successful deliveries.
Station-weather context has exactly `schema_version=1` and `mappings`, a list
of `{station_id, location_id, model}`. A station/model maps to one location;
all mapped stations must exist in the catalog. Each included station and every
weather row's station/location/model must have a mapping. Freeze catalog sensors
by station/sensor order and mappings by station/model/location order. These are
declared context, not proof of source stationarity or historical coverage.

Manifest fields are exactly `schema_version=1`, `snapshot_id`, `metadata`,
`files`, `record_counts`, `input_record_count`, `duplicate_source_records`,
`kafka_coordinates_missing`, and `weather_availability`. Files are exactly the
three data/context names above, with byte count and SHA-256 for each.
`snapshot_id` is SHA-256 of canonical JSON of all other manifest fields, without
a trailing LF. A trusted copy of this ID can pin import against replacement of
both data and manifest; internal checksums alone are not authenticity proof.

Metadata has exactly `code_version` (40-character Git SHA), `catalog_version`,
`mapping_version`, `window_start`, `window_end`, `source_cutoff`,
`selection_criteria`, `stationary_policy`, `cadence_policy`, and
`availability_limitations`. Version/policy strings are nonempty, the window is
aware and increasing, source cutoff is `{kind, reference}` with nonempty strings,
and availability limitations is a list of nonempty strings. All are supplied
explicitly; export does not read a clock or derive metadata from current Git.
The window describes intended analysis, not a filter or completeness assertion;
revisions and weather vintages outside it can remain necessary context.

Weather availability reports fetch-basis counts, records with valid time before
availability (retrospective), and unknown issue-time counts. Preserve original
availability/issue times. These counts are not a forecast-feasibility verdict.
Durable identity is `(kind, namespace, id, index)`, independent of topic or broker
metadata. Duplicate source identities with identical row content collapse;
conflicting content, topics or coordinates are an error. Distinct durable
references remain distinct deliveries even
when payload bytes match. Inputs are bounded explicitly (default 100,000 records)
and overflow fails rather than truncating. Publication creates a new directory
and writes manifest last; existing destinations are never overwritten. Import
checks file hashes, pinned ID when supplied, schemas, ordering, indices, source
hashes, both domains and catalog/mapping completeness again.

## Paired experiment transport v2 — implemented locally (P1.5/P2)

`streaming/quality/contracts_v2.py` implements the fields below. Snapshot
`record_number` is zero-based, so v2 `source_record_ref.record_number` is a
nonnegative integer (v1 stays positive). Publishing and Spark dispatch remain P4.1.

Keep existing `quality_replay_raw` and wrapper v1 for compatibility. Proposed new
topics are `quality_replay_normal` and `quality_replay_noisy`. Initialize and
allowlist them explicitly in producer, dispatcher, Spark arguments and deployment.
Do not rely on a prefix check. Live jobs never subscribe to these topics.

Required wrapper v2 fields:

```text
schema_version = 2
comparison_id
run_id
mode = normal | noisy
dataset_kind = controlled_corruption
delivery_id
original_topic = air_quality_raw | weather_raw
original_key_base64 = string | null
source_record_ref = {snapshot_sha256, record_number}
payload_base64
payload_sha256
scheduled_release_index
published_at = aware timestamp | null
```

Both modes are experiment data; normal is not labeled as live/original source.
Use one comparison ID, different run IDs, the same snapshot/config family and
rules, with separate checkpoint namespaces. The run manifest freezes mode and
topic; a wrapper whose mode contradicts the topic/run is rejected.

Unknown fields are rejected. No original value, fault name, expected repair,
expected flag or answer-bearing annotation is allowed. Processors do not get
read access to the source snapshot or evaluator manifest; their legitimate
catalog/mapping context is mounted separately.

A delivery ID identifies a planned delivery. Retry of the same delivery preserves
it; a deliberately injected duplicate has its own delivery ID and duplicate
relationship only in the private manifest. Receipt identity is Kafka
topic/partition/offset plus cluster/dataset scope, independent of event identity.
Same delivery ID with a different candidate hash is a conflict, never an update.

## Mutation and integrity semantics

Preserve original snapshot bytes. For representation-only mutations, existing
rules may validate the original semantic hash after canonical repair. For a
new value/unit/flag correction, use canonical source helpers to build a coherent
candidate envelope/revision; retain source response lineage. Mutated candidates
must not falsely claim to be unchanged provider payloads.

Explicit integrity-corruption scenarios intentionally break hashes and expect
quarantine. Do not recompute hashes inside the processor merely to accept damaged
input. Every new fault must specify whether it changes representation, semantic
content, identity or only transport.

For modeled weather, changing content creates a distinct candidate revision/
vintage in experiment scope. Preserve or advance availability according to the
scenario; never backdate it. A PM2.5 correction retains observation identity and
advances collection/ingestion chronology coherently.

## Decision v2 — implemented locally (P2)

Fields: `schema_version=2`, `rule_version`, `domain` (`pm25`/`weather`),
`disposition`, `reason`, `detail`, `received_sha256`, `identity`, `timestamps`,
`pm25`, `weather`, `quality_flags`, `usable`, `repair_actions`, `warnings`.
A weather decision's `weather.variables` map holds `received_value/unit`,
`canonical_value/unit`, `quality_flags`, `repair_actions` and `usable` per
variable; the record is usable when at least one variable is. Record-level
weather flags are `<variable>:<flag>`. Quarantine has null identity/values.

Common fields: schema/rule version, domain, disposition, reason, received hash,
trusted identity (nullable), repairs, warnings, input timestamps and lineage.

PM2.5 decisions retain current event/revision/station/sensor/period fields,
canonical value, flags and usability. Weather decisions add location/model/
valid-time/availability/vintage and a variable map containing received value/unit,
canonical value/unit, flags, repairs and usability.

An invalid wrapper is a transport rejection. A valid wrapper with malformed inner
bytes yields a quarantine decision. Quarantine has no trusted observation identity
and cannot retract prior facts. An identifiable unusable observation is accepted
with flags and can supersede a prior usable revision.

Do not derive run identity from source identity: identical source events in two
experiments must remain separate.

## Product keys and lineage — target P4/P5

PM2.5 hourly key: dataset scope, run ID when applicable, rule version, station ID,
UTC hour. Resolve each eligible sensor's revisions first, then average usable
sensor-hour values. Include usable/expected sensor counts, coverage or unknown
reason, flags/warnings and invalidation status.

Weather keys include location, model, valid time and the required availability
selection context; never collapse all vintages into one value usable for every
forecast origin.

Every product carries a product schema version, input/dependency version,
catalog/mapping version, execution path, generation/cutoff when applicable and
processing timestamps. See [batch/serving](batch-serving.md) for read fencing.

## Compatibility acceptance

P1/P2 must retain v1 fixtures, reject unknown/invalid v2 fields, round-trip arbitrary
payload bytes, distinguish absent from null fields, preserve UTC precision, and
exercise both source domains. Contract fixtures precede distributed implementation.

## MongoDB storage

**Implemented:** serving schema v2, experiment quality schema v1 and product schema v1
(batch generations, products and dependency state).
**Target:** predictions and other P7+ collections. `database.MongoDB` is the existing persistence boundary; it owns
connections, validators/indexes and guarded writes, not polling or scheduling.

### Database roles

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

### Implemented catalog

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

### Implemented air-quality facts

| Collection | Identity | Behavior |
| --- | --- | --- |
| `measurement_revisions` | Event ID + revision hash | Immutable source content revisions |
| `measurements` | Event ID | Winning revision for one observation period |
| `latest_measurements` | Source-qualified sensor ID | Latest detailed period, with corrections |
| `source_latest` | Source-qualified sensor ID | Instant source snapshot, reporting period unknown |
| `scanned_hours` | Sensor ID and hour | Whole-hour value kept from the latest-value scan; expires after 100 days |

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

### Implemented weather

`weather_vintages` uses `vintage_id` and retains location/model/valid time,
`available_at`, nullable issue time, original hourly values/units and response
lineage. Its location/model/valid-time/descending-availability index supports
`get_weather(..., available_before=origin)`.

Several vintages can exist for a valid hour. Never overwrite historical fetch
availability or return a later vintage as a historical feature.

### Implemented control and rejection state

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

### Implemented experiment quality v1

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

### Implemented product collections — schema v1 (P5)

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

`streaming.speed` (P4) writes the last two. Earlier proposals of `input_changes`,
`speed_hourly_views` and `speed_weather_views` are replaced by `key_dependencies`: one
document makes conditional publication atomic. Vintage times are fixed-width UTC text
with microseconds, because BSON dates hold only milliseconds. Names taken from input
(variables, flags) are stored as values, never as field names. Generations are kept;
there is no deletion policy yet.

### Implemented speed collections — speed schema v1 (P4)

`database/speed.py` (`initialize_speed`) creates these with strict validators, versioned
separately from product schema v1 (`SPEED_SCHEMA_VERSION`). Live and experiment data stay in
their own databases; an experiment-only collection is never created in the live database.

| Collection | Scope | Identity | State |
| --- | --- | --- | --- |
| `speed_facts` | both | Live: hash of the decision; experiment: the `quality_decisions` ID | Insert-only decision of one delivery that feeds a product: `product_key`, `entity_id`, `sensor_id`, `event_time` (fixed-width UTC text), canonical `decision_json`, first Kafka position. No TTL |
| `speed_batches` | both | BSON `ObjectId` `_id`; unique `batch_key` (`query\|checkpoint version\|batch id`) | One metrics document per micro-batch ([schema](streaming.md#metrics-p45-speed_batches)); `ObjectId` timestamp is read by monitoring for staleness checks; TTL 14 days on `created_at`; the only TTL |
| `speed_rejections` | experiment | Kafka record | Records the shared rules could not process (`rule_error`), raw bytes kept |
| `experiment_runs` | experiment | Run ID | Immutable run: comparison ID, mode, snapshot hash (`snapshot_id`), rule version, injector version, wrapper version, topic, source (`speed-job` or `register-run`), `created_at`. Read by `api.repository` |

The experiment `stations`/`station_weather` rows written for the API are minimal and
insert-only (stationary, `pm25`; names and coordinates null). Facts are not counters:
every count in a product is recomputed from the stored unique facts.

### Forecast collections — implemented in P7 (`FORECAST_SCHEMA_VERSION = 1`)

`database/forecasts.py` (`initialize_forecasts`) creates these collections with strict
validators and indexes, isolated per scope (`live` vs. `experiment`) in their respective
databases.

| Collection | Scope | Unique key | Required state |
| --- | --- | --- | --- |
| `models` | both | `model_id` | Immutable model card, artifact path, split/feature lineage, per-horizon metrics, promotion outcome and `serving` flag |
| `predictions` | both | `(scope, run_id, station_id, origin, horizon_hours, model_id)` | Prediction (`prediction_ug_m3`), `valid_time`, `input_cutoff` and `quality_status` (`ok`/`degraded`/`unavailable`) |

### Target product collections — optional future

| Collection | Proposed unique key | Required state |
| --- | --- | --- |
| `graph_results` | Graph version + entity ID | Optional P9 Mongo mirror (currently written as Parquet + `summary.json` under `graph/<graph_version>/`) |

Every product has its own schema version. Do not simply change the source schema
v2 marker because derived products were added. Exact compound indexes follow
bounded API access patterns, with scope/run/rule leading where appropriate.

Single-document atomic updates and immutable artifacts are available without
assuming a MongoDB replica-set transaction capability. The change-journal,
publication and read-fencing protocol is specified in
[batch/serving](batch-serving.md); implement it explicitly rather than assuming
fact and version writes are atomic.

### Migration and retention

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
