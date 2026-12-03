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
| Injector | injector-v1, injector-v2 | injector-v3-multisource implemented (`streaming/quality_paired.py`); v1/v2 unchanged |
| Warnings | — | warnings-v1 (`streaming/quality/warnings.py`), advisory only |
| Frozen snapshot | Existing PM2.5 envelope JSONL | Explicit multisource snapshot format v1 |
| Product/API | Not implemented | Initial versioned contracts in P4–P6 |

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
