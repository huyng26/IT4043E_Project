"""Frozen multisource transport, context and integrity contracts (no services)."""

import base64
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from collectors.snapshot import (
    build_row, export_snapshot, load_snapshot, load_snapshot_contents, outbox_records,
    validate_row,
)
from models import MeasurementEvent, canonical_json, digest

FIXTURES = Path(__file__).parent / "fixtures" / "snapshot"


def fixture(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def outbox():
    return [json.loads(line) for line in (FIXTURES / "outbox.jsonl").read_text().splitlines()]


def records():
    return list(outbox_records(outbox(), namespace="synthetic-fixture"))


def encode(value):
    return (canonical_json(value) + "\n").encode()


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.catalog = fixture("catalog.json")
        self.mappings = fixture("station-weather.json")
        self.metadata = fixture("metadata.json")

    def export(self, rows=None, name="snapshot", **kwargs):
        return export_snapshot(
            records() if rows is None else rows, self.root / name,
            catalog=self.catalog, mappings=self.mappings, metadata=self.metadata, **kwargs,
        )

    def rewrite_manifest(self, path, filename=None, raw=None, **changes):
        """Simulate a self-consistent changed artifact, not just a stale checksum."""
        manifest = json.loads((path / "manifest.json").read_bytes())
        if filename is not None:
            (path / filename).write_bytes(raw)
            manifest["files"][filename] = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        manifest.update(changes)
        manifest["snapshot_id"] = digest({k: v for k, v in manifest.items() if k != "snapshot_id"})
        (path / "manifest.json").write_bytes(encode(manifest))

    def test_round_trip_preserves_exact_source_payloads_and_unknown_cadence(self):
        source = records()
        before = copy.deepcopy(source)
        manifest = self.export(source)
        loaded, rows = load_snapshot(self.root / "snapshot", expected_snapshot_id=manifest["snapshot_id"])
        self.assertEqual(loaded, manifest)
        self.assertEqual(source, before)
        for original, saved in zip(source, rows):
            self.assertEqual(validate_row(original), validate_row(saved))
            self.assertEqual(saved["source_ref"]["kafka"], None)
            self.assertEqual(saved["captured_at"], "2026-01-02T01:05:00.123456Z")
        self.assertEqual(manifest["record_counts"], {"air_quality_raw": 1, "weather_raw": 1})
        self.assertEqual(manifest["kafka_coordinates_missing"], 2)
        self.assertEqual(manifest["weather_availability"], {
            "basis_counts": {"recorded_fetch_time": 1},
            "retrospective_records": 1, "unknown_issue_time_records": 1,
        })
        self.assertIsNone(json.loads((self.root / "snapshot/catalog.json").read_bytes())["sensors"][0]["expected_period_seconds"])

    def test_deterministic_order_does_not_depend_on_input_order_or_input_indices(self):
        first = self.export(name="first")
        rows = list(reversed(records()))
        for index, row in enumerate(rows):
            row["record_number"] = index + 50
        second = self.export(rows, name="second")
        self.assertEqual(first, second)
        for name in ("manifest.json", "records.jsonl", "catalog.json", "station-weather.json"):
            self.assertEqual((self.root / "first" / name).read_bytes(), (self.root / "second" / name).read_bytes())

    def test_load_contents_exposes_verified_context_and_original_envelopes(self):
        manifest = self.export()
        path = self.root / "snapshot"
        contents = load_snapshot_contents(path, expected_snapshot_id=manifest["snapshot_id"])
        self.assertEqual((contents.manifest, contents.rows), load_snapshot(path))
        self.assertEqual(contents.catalog, self.catalog)
        self.assertEqual(contents.mappings, self.mappings)
        expected = [(row["topic"], row["envelope"]) for row in outbox()]
        self.assertEqual(list(contents.envelopes()), expected)

        (path / "station-weather.json").write_bytes(b"{}\n")
        with self.assertRaisesRegex(ValueError, "checksum mismatch: station-weather.json"):
            load_snapshot_contents(path)

    def test_catalog_and_mapping_order_are_canonical_including_silent_sensors(self):
        extra_sensor = {**self.catalog["sensors"][0], "station_id": "openaq:8", "sensor_id": "99"}
        extra_mapping = {**self.mappings["mappings"][0], "station_id": "openaq:8"}
        self.catalog["sensors"].append(extra_sensor)
        self.mappings["mappings"].append(extra_mapping)
        first = self.export(name="first")
        self.catalog["sensors"].reverse()
        self.mappings["mappings"].reverse()
        second = self.export(name="second")
        self.assertEqual(first, second)
        load_snapshot(self.root / "second")
        path = self.root / "first"
        context = json.loads((path / "catalog.json").read_bytes())
        context["sensors"].reverse()
        self.rewrite_manifest(path, "catalog.json", encode(context))
        with self.assertRaisesRegex(ValueError, "canonical order"):
            load_snapshot(path)

    def test_existing_destination_is_never_overwritten(self):
        self.export()
        before = (self.root / "snapshot/manifest.json").read_bytes()
        with self.assertRaises(FileExistsError):
            self.export()
        self.assertEqual((self.root / "snapshot/manifest.json").read_bytes(), before)
        (self.root / "empty").mkdir()
        with self.assertRaises(FileExistsError):
            self.export(name="empty")

    def test_duplicate_outbox_references_collapse_but_identical_distinct_deliveries_remain(self):
        source = records()
        extra = copy.deepcopy(source[0])
        extra["source_ref"]["id"] = "a-different-durable-delivery"
        manifest = self.export([*source, source[0], extra])
        self.assertEqual(manifest["input_record_count"], 4)
        self.assertEqual(manifest["duplicate_source_records"], 1)
        self.assertEqual(manifest["record_counts"]["air_quality_raw"], 2)
        self.assertEqual(len(load_snapshot(self.root / "snapshot")[1]), 3)

    def test_conflicting_source_reference_is_an_error(self):
        source = records()
        extra = copy.deepcopy(source[0])
        extra["key_base64"] = base64.b64encode(b"different key").decode()
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.export([*source, extra])
        self.assertFalse((self.root / "snapshot").exists())

    def test_broker_metadata_changes_cannot_disguise_conflicting_outbox_content(self):
        source = records()
        extra = copy.deepcopy(source[0])
        extra["source_ref"]["kafka"] = {
            "cluster": "fixture", "topic": "air_quality_raw", "partition": 0, "offset": 10,
        }
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.export([*source, extra])

    def test_source_hash_is_not_repaired_or_filled(self):
        for field in ("event_id", "revision_hash"):
            for topic_index in (0, 1):
                with self.subTest(field=field, topic_index=topic_index):
                    source = outbox()
                    source[topic_index]["envelope"][field] = "0" * 64
                    original = copy.deepcopy(source)
                    with self.assertRaisesRegex(ValueError, "hash|identity/revision/vintage"):
                        self.export(list(outbox_records(source, namespace="fixture")))
                    self.assertEqual(source, original)
        source = outbox()
        del source[0]["envelope"]["revision_hash"]
        with self.assertRaisesRegex(ValueError, "hash"):
            self.export(list(outbox_records(source, namespace="fixture")))

    def test_weather_vintage_integrity_and_unknown_topics_are_rejected(self):
        source = outbox()
        source[1]["envelope"]["vintage_id"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "vintage"):
            self.export(list(outbox_records(source, namespace="fixture")))
        source = outbox()
        source[1]["topic"] = "weather_raw_unknown"
        with self.assertRaisesRegex(ValueError, "unsupported original_topic"):
            self.export(list(outbox_records(source, namespace="fixture")))

    def test_null_and_flagged_corrections_remain_in_the_snapshot(self):
        source = outbox()
        correction = copy.deepcopy(source[0])
        correction["_id"] = "correction"
        envelope = correction["envelope"]
        envelope.update(value=None, source_flags=["source:calibration"],
                        collected_at="2026-01-03T00:00:00Z", ingested_at="2026-01-03T00:00:00Z")
        envelope["provider_payload"]["value"] = None
        event = MeasurementEvent.from_dict(envelope)
        envelope["revision_hash"] = event.revision_hash
        manifest = self.export(list(outbox_records([*source, correction], namespace="fixture")))
        self.assertEqual(manifest["record_counts"]["air_quality_raw"], 2)
        saved = [json.loads(validate_row(row)) for row in load_snapshot(self.root / "snapshot")[1]]
        self.assertTrue(any(row.get("value", 1) is None for row in saved))

    def test_both_domains_and_complete_context_are_required(self):
        for source in ([], records()[:1], records()[1:]):
            with self.subTest(source=source), self.assertRaisesRegex(ValueError, "both"):
                self.export(source)
        self.catalog["sensors"][0]["sensor_id"] = "missing-sensor"
        with self.assertRaisesRegex(ValueError, "missing from catalog"):
            self.export()
        self.catalog = fixture("catalog.json")
        self.mappings["mappings"][0]["location_id"] = "wrong-location"
        with self.assertRaisesRegex(ValueError, "missing from mappings"):
            self.export()

    def test_missing_mapping_and_unknown_mapped_station_are_rejected(self):
        self.mappings["mappings"] = []
        with self.assertRaisesRegex(ValueError, "nonempty"):
            self.export()
        self.mappings = fixture("station-weather.json")
        self.mappings["mappings"][0]["station_id"] = "openaq:unknown"
        with self.assertRaisesRegex(ValueError, "missing from catalog"):
            self.export()

    def test_bounds_fail_instead_of_truncating_even_on_duplicate_inputs(self):
        for max_records in (0, True, -1, 1):
            with self.subTest(max_records=max_records), self.assertRaises(ValueError):
                self.export(max_records=max_records)
        with self.assertRaisesRegex(ValueError, "more than 2"):
            self.export([*records(), records()[0]], max_records=2)
        self.assertFalse((self.root / "snapshot").exists())

    def test_file_and_manifest_tampering_are_detected(self):
        manifest = self.export()
        path = self.root / "snapshot"
        for filename in ("records.jsonl", "catalog.json", "station-weather.json"):
            with self.subTest(filename=filename):
                original = (path / filename).read_bytes()
                (path / filename).write_bytes(original + b" ")
                with self.assertRaisesRegex(ValueError, "checksum"):
                    load_snapshot(path)
                (path / filename).write_bytes(original)
        changed = {**manifest, "input_record_count": 100}
        (path / "manifest.json").write_bytes(encode(changed))
        with self.assertRaisesRegex(ValueError, "snapshot_id"):
            load_snapshot(path)

    def test_trusted_id_rejects_replacement_even_if_internal_hashes_match(self):
        original = self.export()
        path = self.root / "snapshot"
        changed = copy.deepcopy(original["metadata"])
        changed["selection_criteria"] = "Different selected scope"
        self.rewrite_manifest(path, metadata=changed)
        load_snapshot(path)
        with self.assertRaisesRegex(ValueError, "trusted"):
            load_snapshot(path, expected_snapshot_id=original["snapshot_id"])

    def test_import_rechecks_source_hashes_and_context_after_file_hash_replacement(self):
        self.export()
        path = self.root / "snapshot"
        original = (path / "records.jsonl").read_bytes()
        rows = [json.loads(line) for line in original.splitlines()]
        envelope = json.loads(validate_row(rows[0]))
        envelope["revision_hash"] = "0" * 64
        payload = canonical_json(envelope).encode()
        rows[0]["payload_base64"] = base64.b64encode(payload).decode()
        rows[0]["payload_sha256"] = hashlib.sha256(payload).hexdigest()
        self.rewrite_manifest(path, "records.jsonl", b"".join(encode(row) for row in rows))
        with self.assertRaisesRegex(ValueError, "hash mismatch"):
            load_snapshot(path)
        self.rewrite_manifest(path, "records.jsonl", original)
        catalog = copy.deepcopy(self.catalog)
        catalog["sensors"][0]["sensor_id"] = "wrong-sensor"
        self.rewrite_manifest(path, "catalog.json", encode(catalog))
        with self.assertRaisesRegex(ValueError, "missing from catalog"):
            load_snapshot(path)

    def test_import_record_limit_is_enforced(self):
        self.export()
        with self.assertRaisesRegex(ValueError, "more than 1"):
            load_snapshot(self.root / "snapshot", max_records=1)

    def test_import_rechecks_order_indices_accounting_and_context(self):
        self.export()
        path = self.root / "snapshot"
        original = (path / "records.jsonl").read_bytes()
        for raw in (b"".join(reversed(original.splitlines(keepends=True))),
                    original.replace(b'"record_number":0', b'"record_number":5')):
            with self.subTest(raw=raw):
                self.rewrite_manifest(path, "records.jsonl", raw)
                with self.assertRaisesRegex(ValueError, "order|indices"):
                    load_snapshot(path)
        self.rewrite_manifest(path, "records.jsonl", original, record_counts={"air_quality_raw": True, "weather_raw": 1})
        with self.assertRaisesRegex(ValueError, "record_counts"):
            load_snapshot(path)
        self.rewrite_manifest(path, record_counts={"air_quality_raw": 1, "weather_raw": 1}, duplicate_source_records=1)
        with self.assertRaisesRegex(ValueError, "accounting"):
            load_snapshot(path)

    def test_metadata_rejects_unknown_fields_bad_windows_and_boolean_versions(self):
        for field, value in (("unknown", "value"), ("code_version", "main"),
                             ("window_end", "2025-01-01T00:00:00Z"),
                             ("window_start", "2026-01-01T00:00:00"),
                             ("source_cutoff", {}), ("availability_limitations", "unknown")):
            self.metadata = fixture("metadata.json")
            self.metadata[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.export()
        self.metadata = fixture("metadata.json")
        self.catalog["schema_version"] = True
        with self.assertRaises(ValueError):
            self.export()

    def test_unavailable_weather_issue_time_is_not_backdated(self):
        source = outbox()
        source[1]["envelope"]["issue_time"] = "2026-01-05T00:00:00Z"
        with self.assertRaisesRegex(ValueError, "issue_time"):
            self.export(list(outbox_records(source, namespace="fixture")))

    def test_capture_export_preserves_noncanonical_envelope_bytes_without_coordinates(self):
        source = records()
        for index, row in enumerate(source):
            payload = json.dumps(json.loads(validate_row(row)), indent=2, ensure_ascii=False).encode()
            source[index] = build_row(
                original_topic=row["original_topic"], key=b"\xff\x00key", payload=payload,
                source_ref={"kind": "capture", "namespace": "fixture", "id": "response",
                            "index": index, "kafka": None}, captured_at=None,
            )
        self.export(source)
        _, saved = load_snapshot(self.root / "snapshot")
        self.assertEqual([validate_row(r) for r in source], [validate_row(r) for r in saved])
        self.assertTrue(all(row["captured_at"] is None for row in saved))

    def test_malformed_payloads_are_preserved_by_rows_but_refused_as_baseline_inputs(self):
        for payload in (b"\xff\x00", b'{"unfinished', b'{"schema_version":1,"schema_version":1}'):
            source = records()
            source[0]["payload_base64"] = base64.b64encode(payload).decode()
            source[0]["payload_sha256"] = hashlib.sha256(payload).hexdigest()
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                self.export(source)
        self.assertFalse((self.root / "snapshot").exists())

    def test_outbox_coordinates_are_preserved_with_unknown_cluster_explicit(self):
        source = outbox()
        source[0]["broker"] = {"topic": "air_quality_raw", "partition": 2, "offset": 123}
        rows = list(outbox_records(source, namespace="fixture"))
        self.assertEqual(rows[0]["source_ref"]["kafka"], {"cluster": None, **source[0]["broker"]})
        manifest = self.export(rows)
        self.assertEqual(manifest["kafka_coordinates_missing"], 1)

    def test_cli_export_and_verify_and_invalid_input_exit_codes(self):
        output = self.root / "cli-snapshot"
        cmd = [sys.executable, "-m", "collectors.snapshot"]
        result = subprocess.run([
            *cmd, "export", "--outbox-jsonl", str(FIXTURES / "outbox.jsonl"),
            "--namespace", "synthetic-fixture", "--catalog", str(FIXTURES / "catalog.json"),
            "--mappings", str(FIXTURES / "station-weather.json"), "--metadata", str(FIXTURES / "metadata.json"),
            "--output", str(output),
        ], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        snapshot_id = json.loads(result.stdout)["snapshot_id"]
        verify = subprocess.run([*cmd, "verify", str(output), "--expected-snapshot-id", snapshot_id], capture_output=True, text=True)
        self.assertEqual(verify.returncode, 0, verify.stderr)
        self.assertEqual(json.loads(verify.stdout)["snapshot_id"], snapshot_id)
        failed = subprocess.run([*cmd, "verify", str(output), "--expected-snapshot-id", "0" * 64], capture_output=True, text=True)
        self.assertEqual(failed.returncode, 2)
        self.assertNotIn("Traceback", failed.stderr)

    def test_cli_capture_rows_path_and_failed_export_leave_no_output(self):
        source = self.root / "capture.jsonl"
        source.write_bytes(b"".join(encode(row) for row in records()))
        output = self.root / "capture-snapshot"
        args = [
            sys.executable, "-m", "collectors.snapshot", "export", "--records", str(source),
            "--catalog", str(FIXTURES / "catalog.json"),
            "--mappings", str(FIXTURES / "station-weather.json"),
            "--metadata", str(FIXTURES / "metadata.json"), "--output", str(output),
        ]
        result = subprocess.run(args, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        load_snapshot(output)
        source.write_text('{"broken":', encoding="utf-8")
        failed = subprocess.run([*args[:-1], str(self.root / "failed")], capture_output=True, text=True)
        self.assertEqual(failed.returncode, 2)
        self.assertNotIn("Traceback", failed.stderr)
        self.assertFalse((self.root / "failed").exists())

    def test_cli_coverage_reports_verified_missingness_and_weather_availability(self):
        manifest = self.export()
        path = self.root / "snapshot"
        args = [sys.executable, "-m", "collectors.snapshot", "coverage", str(path), "--expected-snapshot-id"]
        result = subprocess.run([*args, manifest["snapshot_id"]], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["snapshot_id"], manifest["snapshot_id"])
        self.assertEqual(report["availability_limitations"], self.metadata["availability_limitations"])
        self.assertIsNone(report["pm25"]["sensors"][0]["expected_sensor_hours"])
        self.assertEqual(report["station_histories"][0]["usable_pm25_hours"], 1)
        self.assertEqual(report["weather"][0]["weather_available_as_of_hour_end"], 0)
        self.assertEqual(report["weather"][0]["weather_fetched_only_after_hour_end"], 1)
        again = subprocess.run([*args, manifest["snapshot_id"]], capture_output=True, text=True)
        self.assertEqual(again.stdout, result.stdout)

        wrong_id = subprocess.run([*args, "0" * 64], capture_output=True, text=True)
        self.assertEqual((wrong_id.returncode, wrong_id.stdout), (2, ""))
        self.assertIn("trusted", wrong_id.stderr)
        (path / "catalog.json").write_bytes(b"{}\n")
        invalid = subprocess.run([*args, manifest["snapshot_id"]], capture_output=True, text=True)
        self.assertEqual((invalid.returncode, invalid.stdout), (2, ""))
        self.assertIn("checksum mismatch: catalog.json", invalid.stderr)


class SnapshotRowTests(unittest.TestCase):
    def test_arbitrary_payload_and_key_bytes_round_trip_at_transport_boundary(self):
        for payload in (b"", b"\xff\xfe\x00", b'{"incomplete', b'{"value": null}'):
            row = build_row(original_topic="weather_raw", key=b"\xffkey", payload=payload,
                            source_ref={"kind": "capture", "namespace": "fixture", "id": "capture-1",
                                        "index": 0, "kafka": None}, captured_at=None)
            self.assertEqual(validate_row(row), payload)
            self.assertEqual(base64.b64decode(row["key_base64"]), b"\xffkey")

    def test_unknown_topic_fields_checksums_and_base64_are_rejected(self):
        for field, value in (("original_topic", "source_catalog"), ("schema_version", True),
                             ("record_number", True), ("extra", "answer"),
                             ("payload_sha256", "0" * 64), ("payload_base64", "@@@@"),
                             ("key_base64", "Zg==="), ("captured_at", "2026-01-01T00:00:00")):
            row = records()[0]
            row[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_row(row)

    def test_noncanonical_base64_padding_bits_and_bad_coordinates_are_rejected(self):
        row = records()[0]
        row["key_base64"] = "Zh=="  # Decodes as f, but canonical f is Zg==.
        with self.assertRaisesRegex(ValueError, "canonical base64"):
            validate_row(row)
        for broker in ({"cluster": None, "topic": "weather_raw", "partition": 0, "offset": 1},
                       {"cluster": None, "topic": "air_quality_raw", "partition": True, "offset": 1}):
            row = records()[0]
            row["source_ref"]["kafka"] = broker
            with self.assertRaises(ValueError):
                validate_row(row)


if __name__ == "__main__":
    unittest.main()
