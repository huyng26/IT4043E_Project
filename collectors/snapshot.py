"""Freeze and verify bounded PM2.5/weather snapshots without contacting sources."""

import argparse
import base64
import binascii
import hashlib
import io
import json
import re
import shutil
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from models import MeasurementEvent, canonical_json, digest, utc_time
from streaming.quality.coverage import parse_catalog
from streaming.source_contracts import validate_weather

SCHEMA_VERSION = 1
TOPICS = ("air_quality_raw", "weather_raw")
DEFAULT_MAX_RECORDS = 100_000
DATA_FILES = ("records.jsonl", "catalog.json", "station-weather.json")
ROW_FIELDS = {
    "schema_version", "record_number", "original_topic", "key_base64",
    "payload_base64", "payload_sha256", "source_ref", "captured_at",
}
METADATA_FIELDS = {
    "code_version", "catalog_version", "mapping_version", "window_start",
    "window_end", "source_cutoff", "selection_criteria", "stationary_policy",
    "cadence_policy", "availability_limitations",
}
MANIFEST_FIELDS = {
    "schema_version", "snapshot_id", "metadata", "files", "record_counts",
    "input_record_count", "duplicate_source_records", "kafka_coordinates_missing",
    "weather_availability",
}


def _object(value, fields, name):
    if not isinstance(value, dict) or set(value) != set(fields):
        raise ValueError(f"{name} must contain exactly: {', '.join(sorted(fields))}")


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a nonempty string")


def _count(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")


def _version(value):
    if type(value) is not int or value != SCHEMA_VERSION:
        raise ValueError("snapshot schema_version must be 1")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON field: {key}")
        result[key] = value
    return result


def _reject_constant(value):
    raise ValueError(f"nonstandard JSON number: {value}")


def _json(raw):
    value = json.loads(raw, object_pairs_hook=_unique_object, parse_constant=_reject_constant)
    canonical_json(value)  # Also reject overflowed JSON floats such as 1e999.
    return value


def _json_bytes(value):
    return (canonical_json(value) + "\n").encode("utf-8")


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _base64(value, name):
    if not isinstance(value, str):
        raise ValueError(f"{name} must be canonical base64")
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as error:
        raise ValueError(f"{name} must be canonical base64") from error
    if base64.b64encode(raw).decode("ascii") != value:
        raise ValueError(f"{name} must be canonical base64")
    return raw


def _source_ref(ref, topic):
    _object(ref, {"kind", "namespace", "id", "index", "kafka"}, "source_ref")
    if ref["kind"] not in ("outbox", "capture"):
        raise ValueError("source_ref.kind must be outbox or capture")
    for field in ("namespace", "id"):
        _text(ref[field], "source_ref." + field)
    if ref["kind"] == "capture":
        _count(ref["index"], "capture index")
    elif ref["index"] is not None:
        raise ValueError("outbox index must be null")
    kafka = ref["kafka"]
    if kafka is not None:
        _object(kafka, {"cluster", "topic", "partition", "offset"}, "source_ref.kafka")
        if kafka["cluster"] is not None:
            _text(kafka["cluster"], "Kafka cluster")
        if kafka["topic"] != topic:
            raise ValueError("Kafka topic must match original_topic")
        for field in ("partition", "offset"):
            _count(kafka[field], "Kafka " + field)


def validate_row(row):
    """Check transport shape/checksum; return the exact payload bytes.

    Inner source semantics are checked separately at export/import, allowing
    this byte-level contract to round-trip arbitrary payload and key bytes.
    """
    _object(row, ROW_FIELDS, "snapshot row")
    _version(row["schema_version"])
    _count(row["record_number"], "record_number")
    if row["original_topic"] not in TOPICS:
        raise ValueError("unsupported original_topic")
    _source_ref(row["source_ref"], row["original_topic"])
    if row["captured_at"] is not None:
        utc_time(row["captured_at"], "captured_at")
    if row["key_base64"] is not None:
        _base64(row["key_base64"], "key_base64")
    payload = _base64(row["payload_base64"], "payload_base64")
    if row["payload_sha256"] != _sha(payload):
        raise ValueError("payload_sha256 does not match exact payload bytes")
    return payload


def build_row(*, original_topic, key, payload, source_ref, captured_at, record_number=0):
    """Wrap already captured envelope bytes; never regenerate source content."""
    if not isinstance(payload, bytes) or (key is not None and not isinstance(key, bytes)):
        raise ValueError("payload and non-null key must be bytes")
    row = {
        "schema_version": SCHEMA_VERSION,
        "record_number": record_number,
        "original_topic": original_topic,
        "key_base64": None if key is None else base64.b64encode(key).decode("ascii"),
        "payload_base64": base64.b64encode(payload).decode("ascii"),
        "payload_sha256": _sha(payload),
        "source_ref": source_ref,
        "captured_at": captured_at,
    }
    validate_row(row)
    return row


def outbox_records(rows, *, namespace, kafka_cluster=None):
    """Adapt a frozen outbox export using the existing Kafka serialization.

    This consumes mappings, not a live Mongo cursor. Freeze the database export
    first; the outbox can be repaired while a cursor is reading it.
    """
    _text(namespace, "outbox namespace")
    if kafka_cluster is not None:
        _text(kafka_cluster, "Kafka cluster")
    for row in rows:
        key = row["key"]
        if key is not None and not isinstance(key, str):
            raise ValueError("outbox key must be a string or null")
        broker = row.get("broker")
        if broker is not None:
            _object(broker, {"topic", "partition", "offset"}, "outbox broker")
        yield build_row(
            original_topic=row["topic"],
            key=None if key is None else key.encode("utf-8"),
            payload=canonical_json(row["envelope"]).encode("utf-8"),
            source_ref={
                "kind": "outbox", "namespace": namespace, "id": row["_id"],
                "index": None,
                "kafka": None if broker is None else {"cluster": kafka_cluster, **broker},
            },
            captured_at=row["envelope"]["collected_at"],
        )


def _metadata(metadata):
    _object(metadata, METADATA_FIELDS, "snapshot metadata")
    if not isinstance(metadata["code_version"], str) or not re.fullmatch(
        "[0-9a-f]{40}", metadata["code_version"]
    ):
        raise ValueError("code_version must be a 40-character lowercase Git SHA")
    for field in ("catalog_version", "mapping_version", "selection_criteria",
                  "stationary_policy", "cadence_policy"):
        _text(metadata[field], field)
    if utc_time(metadata["window_start"], "window_start") >= utc_time(
        metadata["window_end"], "window_end"
    ):
        raise ValueError("snapshot window must increase")
    _object(metadata["source_cutoff"], {"kind", "reference"}, "source_cutoff")
    for field, value in metadata["source_cutoff"].items():
        _text(value, "source_cutoff." + field)
    limitations = metadata["availability_limitations"]
    if not isinstance(limitations, list):
        raise ValueError("availability_limitations must be a list")
    for value in limitations:
        _text(value, "availability limitation")


def _context(catalog, mappings):
    _object(catalog, {"schema_version", "sensors"}, "catalog")
    _version(catalog["schema_version"])
    sensors = parse_catalog(catalog)
    if not sensors:
        raise ValueError("catalog must contain sensors")
    for sensor in sensors:
        if ":" not in sensor["station_id"] or not all(sensor["station_id"].split(":", 1)):
            raise ValueError("catalog station_id must be source-qualified")
        if (sensor["active_from"] is not None and sensor["active_to"] is not None
                and sensor["active_from"] >= sensor["active_to"]):
            raise ValueError("catalog activity bounds must increase")
    inventory = {(sensor["station_id"], sensor["sensor_id"]) for sensor in sensors}
    stations = {station for station, _ in inventory}
    _object(mappings, {"schema_version", "mappings"}, "station-weather context")
    _version(mappings["schema_version"])
    if not isinstance(mappings["mappings"], list) or not mappings["mappings"]:
        raise ValueError("station-weather mappings must be a nonempty list")
    lookup = {}
    for row in mappings["mappings"]:
        _object(row, {"station_id", "location_id", "model"}, "weather mapping")
        for field, value in row.items():
            _text(value, "mapping " + field)
        key = row["station_id"], row["model"]
        if row["station_id"] not in stations:
            raise ValueError("mapped station is missing from catalog")
        if key in lookup:
            raise ValueError("duplicate station/model mapping")
        lookup[key] = row["location_id"]
    return inventory, lookup


def _source(row, inventory, mappings):
    envelope = _json(validate_row(row))
    if not isinstance(envelope, dict):
        raise ValueError("source envelope must be an object")
    _version(envelope.get("schema_version"))
    if envelope.get("status") == "rejected":
        raise ValueError("collector-rejected envelopes cannot form a baseline snapshot")
    if row["original_topic"] == "air_quality_raw":
        event = MeasurementEvent.from_dict(envelope)
        if event.source != "openaq":
            raise ValueError("snapshot air-quality source must be openaq")
        if (envelope.get("event_id"), envelope.get("revision_hash")) != (
            event.event_id, event.revision_hash
        ):
            raise ValueError("source identity/revision hash mismatch")
        if (event.station_id, event.sensor_id) not in inventory:
            raise ValueError("source sensor is missing from catalog")
        if not any(station == event.station_id for station, _ in mappings):
            raise ValueError("source station is missing a weather mapping")
    else:
        validate_weather(envelope)  # Mutates only this decoded copy, never source bytes.
        if "issue_time" not in envelope:
            raise ValueError("weather issue_time must be explicit (null when unknown)")
        if envelope["issue_time"] is not None:
            issue = utc_time(envelope["issue_time"], "issue_time")
            if issue > utc_time(envelope["available_at"], "available_at"):
                raise ValueError("weather issue_time cannot follow availability")
        _text(envelope.get("availability_basis"), "weather availability_basis")
        stations = envelope.get("station_ids")
        if (not isinstance(stations, list) or not stations
                or any(not isinstance(station, str) for station in stations)
                or len(set(stations)) != len(stations)):
            raise ValueError("weather station_ids must be a nonempty unique string list")
        for station in stations:
            if mappings.get((station, envelope["model"])) != envelope["location_id"]:
                raise ValueError("weather station/location/model is missing from mappings")
    return envelope


def _order(row):
    return row["original_topic"], canonical_json(row["source_ref"])


def _identity(row):
    ref = row["source_ref"]
    return ref["kind"], ref["namespace"], ref["id"], ref["index"]


def _bounded_rows(records, max_records):
    if type(max_records) is not int or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    unique, count = {}, 0
    for count, row in enumerate(records, 1):
        if count > max_records:
            raise ValueError(f"more than {max_records} input records; narrow the frozen export")
        validate_row(row)
        # Take a JSON copy so caller mutation cannot alter frozen content.
        row = _json(canonical_json({**row, "record_number": 0}))
        key = _identity(row)
        if key in unique and unique[key] != row:
            raise ValueError("conflicting content for the same durable source reference")
        unique[key] = row
    ordered = [dict(row, record_number=index)
               for index, row in enumerate(sorted(unique.values(), key=_order))]
    return ordered, count


def _summaries(rows, catalog, mappings):
    inventory, lookup = _context(catalog, mappings)
    counts, bases = Counter(), Counter()
    retrospective = unknown_issue = missing_kafka = 0
    for row in rows:
        envelope = _source(row, inventory, lookup)
        counts[row["original_topic"]] += 1
        missing_kafka += row["source_ref"]["kafka"] is None
        if row["original_topic"] == "weather_raw":
            bases[envelope["availability_basis"]] += 1
            retrospective += utc_time(envelope["valid_time"], "valid_time") < utc_time(
                envelope["available_at"], "available_at"
            )
            unknown_issue += envelope["issue_time"] is None
    if any(counts[topic] == 0 for topic in TOPICS):
        raise ValueError("snapshot requires both air_quality_raw and weather_raw")
    return {
        "record_counts": {topic: counts[topic] for topic in TOPICS},
        "kafka_coordinates_missing": missing_kafka,
        "weather_availability": {
            "basis_counts": dict(sorted(bases.items())),
            "retrospective_records": retrospective,
            "unknown_issue_time_records": unknown_issue,
        },
    }


def export_snapshot(records, output, *, catalog, mappings, metadata,
                    max_records=DEFAULT_MAX_RECORDS):
    """Write a new immutable snapshot and return its content manifest.

    Bounded local tooling, not a distributed archive exporter. All validation
    precedes publication. A directory without its final manifest is incomplete.
    """
    _metadata(metadata)
    rows, input_count = _bounded_rows(records, max_records)
    summary = _summaries(rows, catalog, mappings)
    catalog = {**catalog, "sensors": sorted(catalog["sensors"], key=lambda s: (s["station_id"], s["sensor_id"]))}
    mappings = {**mappings, "mappings": sorted(mappings["mappings"], key=lambda m: (m["station_id"], m["model"], m["location_id"]))}
    contents = {
        "records.jsonl": b"".join(_json_bytes(row) for row in rows),
        "catalog.json": _json_bytes(catalog),
        "station-weather.json": _json_bytes(mappings),
    }
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "metadata": metadata,
        "files": {name: {"bytes": len(raw), "sha256": _sha(raw)} for name, raw in contents.items()},
        "input_record_count": input_count,
        "duplicate_source_records": input_count - len(rows),
        **summary,
    }
    manifest["snapshot_id"] = digest(manifest)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    try:
        for name, raw in contents.items():
            with (output / name).open("xb") as handle:
                handle.write(raw)
        with (output / "manifest.json").open("xb") as handle:
            handle.write(_json_bytes(manifest))
    except BaseException:
        shutil.rmtree(output)
        raise
    return manifest


@dataclass
class SnapshotContents:
    """One verified read of the manifest, records, and their frozen context."""

    manifest: dict
    rows: list[dict]
    catalog: dict
    mappings: dict

    def envelopes(self, *, topic=None):
        """Yield the original topic and a decoded copy of each source envelope."""
        for row in self.rows:
            if topic is None or row["original_topic"] == topic:
                yield row["original_topic"], _json(validate_row(row))


def load_snapshot_contents(path, *, expected_snapshot_id=None, max_records=DEFAULT_MAX_RECORDS):
    """Verify all snapshot files and return the records with their validated context."""
    path = Path(path)
    manifest = _json((path / "manifest.json").read_bytes())
    _object(manifest, MANIFEST_FIELDS, "snapshot manifest")
    _version(manifest["schema_version"])
    content_id = digest({k: v for k, v in manifest.items() if k != "snapshot_id"})
    if manifest["snapshot_id"] != content_id:
        raise ValueError("snapshot_id does not match manifest content")
    if expected_snapshot_id is not None and content_id != expected_snapshot_id:
        raise ValueError("snapshot_id does not match trusted expected_snapshot_id")
    _metadata(manifest["metadata"])
    _object(manifest["files"], DATA_FILES, "manifest files")
    files = {}
    for name in DATA_FILES:
        spec = manifest["files"][name]
        _object(spec, {"bytes", "sha256"}, "file specification")
        _count(spec["bytes"], "file bytes")
        raw = (path / name).read_bytes()
        if len(raw) != spec["bytes"] or _sha(raw) != spec["sha256"]:
            raise ValueError(f"snapshot file checksum mismatch: {name}")
        files[name] = raw
    if type(max_records) is not int or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    rows = []
    for index, line in enumerate(io.BytesIO(files["records.jsonl"]), 1):
        if index > max_records:
            raise ValueError(f"more than {max_records} input records; narrow the frozen export")
        rows.append(_json(line))
    ordered, count = _bounded_rows(rows, max_records)
    if rows != ordered or count != len(ordered):
        raise ValueError("snapshot rows must have canonical order, unique references and sequential indices")
    if files["records.jsonl"] != b"".join(_json_bytes(row) for row in rows):
        raise ValueError("records.jsonl must use canonical JSON with LF endings")
    catalog = _json(files["catalog.json"])
    mappings = _json(files["station-weather.json"])
    summary = _summaries(rows, catalog, mappings)
    # Canonical comparison distinguishes JSON booleans from numeric counters.
    for field, expected in summary.items():
        if canonical_json(manifest[field]) != canonical_json(expected):
            raise ValueError(f"manifest {field} does not match snapshot records")
    for field in ("input_record_count", "duplicate_source_records"):
        _count(manifest[field], field)
    if manifest["input_record_count"] != len(rows) + manifest["duplicate_source_records"]:
        raise ValueError("manifest input/duplicate accounting mismatch")
    for name, context in (("catalog.json", catalog), ("station-weather.json", mappings)):
        if files[name] != _json_bytes(context):
            raise ValueError(f"{name} must use canonical JSON with LF ending")
    if catalog["sensors"] != sorted(catalog["sensors"], key=lambda s: (s["station_id"], s["sensor_id"])):
        raise ValueError("catalog sensors must use canonical order")
    if mappings["mappings"] != sorted(mappings["mappings"], key=lambda m: (m["station_id"], m["model"], m["location_id"])):
        raise ValueError("station-weather mappings must use canonical order")
    return SnapshotContents(manifest, rows, catalog, mappings)


def load_snapshot(path, *, expected_snapshot_id=None, max_records=DEFAULT_MAX_RECORDS):
    """Verify a frozen snapshot and return its manifest and transport rows."""
    snapshot = load_snapshot_contents(path, expected_snapshot_id=expected_snapshot_id,
                                      max_records=max_records)
    return snapshot.manifest, snapshot.rows


def _read_jsonl(path):
    with Path(path).open("rb") as handle:
        for number, line in enumerate(handle, 1):
            try:
                yield _json(line)
            except (ValueError, UnicodeError) as error:
                raise ValueError(f"{path}:{number}: {error}") from error


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    export = commands.add_parser("export", help="freeze records and legitimate context")
    sources = export.add_mutually_exclusive_group(required=True)
    sources.add_argument("--records", type=Path, help="snapshot-v1 rows with exact envelope bytes")
    sources.add_argument("--outbox-jsonl", type=Path, help="frozen outbox objects (not Extended JSON)")
    export.add_argument("--namespace", help="required with --outbox-jsonl; durable export identity")
    export.add_argument("--kafka-cluster", help="known broker cluster identity, otherwise null")
    for field in ("catalog", "mappings", "metadata", "output"):
        export.add_argument("--" + field, type=Path, required=True)
    verify = commands.add_parser("verify", help="verify all files and source/context contracts")
    coverage = commands.add_parser("coverage", help="report PM2.5 coverage and weather availability")
    for command in (verify, coverage):
        command.add_argument("snapshot", type=Path)
        command.add_argument("--expected-snapshot-id", help="trusted content ID from the export")
    for command in (export, verify, coverage):
        command.add_argument("--max-records", type=int, default=DEFAULT_MAX_RECORDS)
    args = parser.parse_args(argv)
    try:
        if args.command == "export":
            if args.outbox_jsonl:
                if not args.namespace:
                    raise ValueError("--outbox-jsonl requires --namespace")
                records = outbox_records(_read_jsonl(args.outbox_jsonl), namespace=args.namespace,
                                         kafka_cluster=args.kafka_cluster)
            else:
                if args.namespace or args.kafka_cluster:
                    raise ValueError("--namespace/--kafka-cluster apply only to --outbox-jsonl")
                records = _read_jsonl(args.records)
            result = export_snapshot(
                records, args.output, catalog=_json(args.catalog.read_bytes()),
                mappings=_json(args.mappings.read_bytes()), metadata=_json(args.metadata.read_bytes()),
                max_records=args.max_records,
            )
        else:
            snapshot = load_snapshot_contents(args.snapshot, expected_snapshot_id=args.expected_snapshot_id,
                                              max_records=args.max_records)
            if args.command == "coverage":
                from collectors.snapshot_coverage import snapshot_coverage

                result = snapshot_coverage(snapshot)
            else:
                result = snapshot.manifest
    except (ValueError, KeyError, TypeError, OSError, UnicodeError, OverflowError) as error:
        print(f"snapshot: {error}", file=sys.stderr)
        return 2
    print(canonical_json(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
