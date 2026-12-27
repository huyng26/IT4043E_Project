"""P6 API parts that need only the standard library."""

import ast
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from api import cursors
from api.errors import Conflict, InvalidRequest, NotFound, Unavailable
from api.quality import excerpt, matches, sanitize_decision
from api.report_builder import build_report
from api.reports import ReportRepository
from api.repository import MAX_SCAN, MongoRepository

NOW = datetime(2026, 3, 1, 12, 20, tzinfo=timezone.utc)
ROOT = Path(__file__).parent.parent


class FakeCursor(list):
    def sort(self, key, direction=1):
        for name, _ in reversed([(key, direction)] if isinstance(key, str) else key):
            list.sort(self, key=lambda row: row[name])
        return self

    def limit(self, count):
        return FakeCursor(self[:count])


class FakeCollection:
    def __init__(self, rows=()):
        self.rows = list(rows)

    def find(self, query=None):
        return FakeCursor(r for r in self.rows if _match(r, query or {}))

    def find_one(self, query):
        return next(iter(self.find(query)), None)

    def distinct(self, field, query):
        return list({r[field] for r in self.find(query)})


def _match(row, query):
    for key, want in query.items():
        have = row.get(key)
        if key == "$or":
            if not any(_match(row, q) for q in want):
                return False
        elif isinstance(want, dict):
            if "$gt" in want and not (have is not None and have > want["$gt"]):
                return False
            if "$in" in want and have not in want["$in"]:
                return False
            if "$regex" in want:
                import re
                if not re.search(want["$regex"], have or "", re.I):
                    return False
        elif isinstance(have, list):
            if want not in have:
                return False
        elif have != want:
            return False
    return True


class FakeDatabase:
    def __init__(self, **collections):
        self.collections = {k: FakeCollection(v) for k, v in collections.items()}

    def __getattr__(self, name):
        return self.collections.setdefault(name, FakeCollection())

    def command(self, _):
        return {"ok": 1}


class PyMongoError(Exception):
    """Same name as the driver's base error; matched by class name."""


class BrokenDatabase:
    def __getattr__(self, name):
        raise PyMongoError("mongodb://user:secret@host:27017 timed out")


def station(identity, **fields):
    return {"_id": identity, "schema_version": 2, "name": f"Name {identity}", "is_mobile": False,
            "parameter_names": ["pm25"], "country_code": "VN",
            "geo": {"type": "Point", "coordinates": [105.8, 21.0]}, **fields}


def decision_row(index, *, rule="rules-v1", disposition="accepted", repairs=(), reason=None, run="r"):
    decision = {
        "schema_version": 1, "rule_version": rule, "disposition": disposition, "reason": reason,
        "detail": None, "received_sha256": "0" * 64, "station_id": "openaq:1",
        "period_start": "2026-01-01T00:00:00Z", "received_value": " 4 ", "received_unit": "ug/m3",
        "value_ug_m3": 4.0, "usable": disposition == "accepted", "quality_flags": [],
        "repair_actions": list(repairs)}
    return {"_id": f"d{index:05}", "run_id": run, "delivery_id": f"{run}:r{index}:correction",
            "rule_version": rule, "scheduled_release_index": index, "disposition": disposition,
            "decision_json": json.dumps(decision)}


def records(repository, **overrides):
    return repository.quality_records(**{
        "scope": "experiment", "run_id": "r", "domain": None, "kind": None, "reason": None,
        "rule_version": None, "limit": 10, "after": None, **overrides})


class CursorTests(unittest.TestCase):
    FILTERS = {"scope": "experiment", "run_id": "r1", "start": NOW}

    def test_round_trip(self):
        token = cursors.encode("history", self.FILTERS, after="k", generation="g")
        self.assertEqual(cursors.decode(token, "history", self.FILTERS), ("k", "g"))

    def test_a_cursor_is_bound_to_route_scope_run_and_filters(self):
        token = cursors.encode("history", self.FILTERS, after="k", generation="g")
        for route, filters in (
            ("weather", self.FILTERS),
            ("history", {**self.FILTERS, "scope": "live"}),
            ("history", {**self.FILTERS, "run_id": "r2"}),
            ("history", {**self.FILTERS, "start": NOW + timedelta(hours=1)}),
        ):
            with self.subTest(route=route, filters=filters), self.assertRaises(InvalidRequest) as caught:
                cursors.decode(token, route, filters)
            self.assertEqual(caught.exception.code, "cursor_mismatch")

    def test_malformed_cursors(self):
        for token in ("", "!!", "e30", "bnVsbA", "é", "x" * 5000, "W10"):
            with self.subTest(token=token[:10]), self.assertRaises(InvalidRequest):
                cursors.decode(token, "history", self.FILTERS)

    def test_generation_change(self):
        cursors.check_generation("g", "g")
        with self.assertRaises(Conflict):
            cursors.check_generation("g", "h")


class SanitizeTests(unittest.TestCase):
    def test_excerpt_is_bounded_and_printable(self):
        self.assertLessEqual(len(excerpt("x" * 10_000)), 161)
        self.assertNotIn("\x00", excerpt("a\x00b"))
        self.assertIsNone(excerpt(None))
        self.assertIs(excerpt(False), False)
        self.assertIsInstance(excerpt(2**70), str)

    def test_quarantine_has_no_identity(self):
        record = sanitize_decision({"disposition": "quarantined", "reason": "invalid_json",
                                    "domain": "weather", "identity": None}, record_id="x")
        self.assertIsNone(record["station_id"])
        self.assertEqual(record["kinds"], ["quarantine"])
        self.assertEqual(record["fields"], [])

    def test_weather_flag_matches_bare_or_qualified(self):
        record = {"domain": "weather", "kinds": ["flag"], "reason": None, "repairs": [],
                  "flags": ["temperature_2m:missing_value"]}
        for reason in ("missing_value", "temperature_2m:missing_value"):
            self.assertTrue(matches(record, domain=None, kind=None, reason=reason))
        self.assertFalse(matches(record, domain=None, kind=None, reason="other"))


class MongoRepositoryTests(unittest.TestCase):
    def test_experiment_database_must_not_be_live(self):
        try:
            import pymongo  # noqa: F401
        except ImportError:
            self.skipTest("pymongo is not installed")
        for name in ("urban_air_quality", "urban_air_quality_collector", "custom", "custom_collector"):
            repository = MongoRepository.from_environment(
                {"MONGO_DATABASE": "custom", "QUALITY_MONGO_DATABASE": name})
            self.addCleanup(repository.close)
            with self.subTest(name=name), self.assertRaises(Unavailable):
                repository.run_info(run_id="r")

    def test_invalid_database_name_only_disables_the_misconfigured_scope(self):
        try:
            from pymongo.errors import InvalidName
        except ImportError:
            self.skipTest("pymongo is not installed")

        def database(name):
            if name == "bad/name":
                raise InvalidName("private driver detail")
            return FakeDatabase()

        for settings, expected, closes_at_setup in (
            ({"MONGO_DATABASE": "bad/name"}, (False, False), True),
            ({"QUALITY_MONGO_DATABASE": "bad/name"}, (True, False), False),
            ({"MONGO_DATABASE": "bad/name", "QUALITY_MONGO_DATABASE": "experiment"}, (False, True), False),
        ):
            with self.subTest(settings=settings), mock.patch("pymongo.MongoClient") as make_client:
                client = make_client.return_value
                client.__getitem__.side_effect = database
                repository = MongoRepository.from_environment(settings)
                self.addCleanup(repository.close)
                checks = repository.readiness()
                self.assertEqual((checks["live_database"]["ok"], checks["experiment_database"]["ok"]), expected)
                self.assertEqual(client.close.call_count, int(closes_at_setup))
                self.assertNotIn("private driver detail", json.dumps(checks))

    def test_missing_resolver_is_unavailable_not_a_crash(self):
        repository = MongoRepository({"live": FakeDatabase()})
        with mock.patch.dict(sys.modules, {"database.serving": None}):
            self.assertFalse(repository.readiness()["serving_resolver"]["ok"])
            with self.assertRaises(Unavailable):
                repository.latest(scope="live", run_id=None, station_id="s")

    def test_each_scope_uses_only_its_own_database(self):
        live, experiment, used = FakeDatabase(), FakeDatabase(), []

        class Resolver:
            def __init__(self, database):
                used.append(database)

            def latest(self, **_):
                return {}

        repository = MongoRepository({"live": live, "experiment": experiment}, resolver=Resolver)
        repository.latest(scope="experiment", run_id="r", station_id="s")
        repository.latest(scope="live", run_id=None, station_id="s")
        self.assertIs(used[0], experiment)
        self.assertIs(used[1], live)
        with self.assertRaises(Unavailable):
            MongoRepository({"live": live}, resolver=Resolver).latest(
                scope="experiment", run_id="r", station_id="s")

    def test_resolver_and_driver_errors_are_translated_without_detail(self):
        for name, expected in (("ServingUnavailable", Unavailable), ("UnknownRun", NotFound),
                               ("PyMongoError", Unavailable)):
            error = type(name, (Exception,), {})("mongodb://user:secret@host")

            class Resolver:
                def __init__(self, _):
                    pass

                def latest(self, **_):
                    raise error

            repository = MongoRepository({"live": FakeDatabase()}, resolver=Resolver)
            with self.subTest(name=name), self.assertRaises(expected) as caught:
                repository.latest(scope="live", run_id=None, station_id="s")
            self.assertNotIn("secret", caught.exception.message)

    def test_readiness_reports_a_broken_database_without_detail(self):
        checks = MongoRepository({"live": BrokenDatabase()}, resolver=object).readiness()
        self.assertFalse(checks["live_database"]["ok"])
        self.assertNotIn("secret", json.dumps(checks))

    def test_catalog_lists_only_stationary_pm25_stations(self):
        database = FakeDatabase(
            stations=[station("openaq:3"), station("openaq:1"), station("openaq:2", is_mobile=True),
                      station("openaq:4", parameter_names=["o3"]), station("openaq:5", is_mobile=None)],
            station_weather=[{"_id": "openaq:1", "weather_location_id": "grid"}])
        repository = MongoRepository({"live": database})
        arguments = {"scope": "live", "run_id": None, "country": None, "query": None, "limit": 1}
        first = repository.stations(**arguments, after=None)
        self.assertEqual(first["rows"][0]["station_id"], "openaq:1")
        self.assertEqual(first["rows"][0]["weather_location_id"], "grid")
        second = repository.stations(**arguments, after=first["next_after"])
        self.assertEqual([r["station_id"] for r in second["rows"]], ["openaq:3"])
        self.assertIsNone(second["next_after"])

    def test_catalog_keeps_stations_with_pm25_and_no_weather(self):
        database = FakeDatabase(
            stations=[station("openaq:1"), station("openaq:2"), station("openaq:3")],
            speed_facts=[
                {"scope": "live", "run_id": "live", "domain": "pm25", "entity_id": "openaq:1"},
                {"scope": "live", "run_id": "live", "domain": "weather", "entity_id": "grid"},
            ],
            active_generations=[{"scope": "live", "run_id": "live", "generation_id": "current"}],
            batch_hourly_views=[{"generation_id": "current", "station_id": "openaq:2"},
                                {"generation_id": "older", "station_id": "openaq:3"}],
            station_weather=[{"_id": "openaq:1", "weather_location_id": "grid"}],
        )
        repository = MongoRepository({"live": database})
        filters = {"scope": "live", "run_id": None, "country": "VN", "query": None, "limit": 1}
        first = repository.stations(**filters, after=None)
        self.assertEqual(first["next_after"], "openaq:1")
        self.assertEqual(first["rows"][0]["weather_location_id"], "grid")
        second = repository.stations(**filters, after=first["next_after"])
        self.assertEqual([row["station_id"] for row in second["rows"]], ["openaq:2"])
        self.assertIsNone(second["rows"][0]["weather_location_id"])
        self.assertIsNone(second["next_after"])

    def test_map_reading_is_the_newer_of_history_and_the_global_latest_scan(self):
        def at(hour):
            return datetime(2026, 3, 1, hour)  # MongoDB returns naive UTC

        def scanned(station_id, value, hour, unit="µg/m³"):
            return {"station_id": station_id, "parameter": "pm25", "unit": unit,
                    "value": value, "observed_at": at(hour)}

        def measured(station_id, value, hour):
            return {"station_id": station_id, "parameter": "pm25",
                    "value_ug_m3": value, "period_end": at(hour)}

        ids = [f"openaq:{n}" for n in range(1, 7)]
        database = FakeDatabase(
            stations=[station(i) for i in ids],
            latest_measurements=[measured("openaq:1", 10.0, 2), measured("openaq:2", 20.0, 9),
                                 measured("openaq:4", 40.0, 2), measured("openaq:5", 50.0, 2)],
            source_latest=[scanned("openaq:1", 11.0, 8), scanned("openaq:2", 21.0, 9),
                           scanned("openaq:3", 31.0, 8), scanned("openaq:4", -999.0, 8),
                           scanned("openaq:5", 51.0, 8, unit="ppm")])
        rows = MongoRepository({"live": database}).stations(
            scope="live", run_id=None, country=None, query=None, limit=10, after=None)["rows"]
        self.assertEqual([r["latest_pm25_ug_m3"] for r in rows],
                         [11.0, 20.0, 31.0, 40.0, 50.0, None])
        self.assertEqual(rows[0]["latest_pm25_at"], at(8).replace(tzinfo=timezone.utc))

    def test_unknown_station(self):
        repository = MongoRepository({"live": FakeDatabase(), "experiment": FakeDatabase()})
        with self.assertRaises(NotFound):
            repository.station(scope="live", run_id=None, station_id="nope")
        # No catalog in the experiment database: nothing to check against.
        repository.station(scope="experiment", run_id="r", station_id="nope")

    def test_records_page_in_release_order_without_delivery_ids(self):
        rows = [decision_row(i, repairs=["numeric_string_parsed"]) for i in range(12)]
        rows.append(decision_row(99, run="other", repairs=["x"]))
        repository = MongoRepository({"experiment": FakeDatabase(quality_decisions=rows[::-1])})
        seen, after = [], None
        while True:
            page = records(repository, limit=5, after=after)
            seen += [r["record_id"] for r in page["rows"]]
            self.assertNotIn("correction", json.dumps(page))
            after = page["next_after"]
            if after is None:
                break
        self.assertEqual(seen, [f"d{i:05}" for i in range(12)])

    def test_records_filter_scan_is_bounded_and_resumable(self):
        rows = [decision_row(i) for i in range(MAX_SCAN + 5)]
        rows.append(decision_row(MAX_SCAN + 5, repairs=["numeric_string_parsed"]))
        repository = MongoRepository({"experiment": FakeDatabase(quality_decisions=rows)})
        page = records(repository, kind="repair")
        self.assertEqual((page["rows"], page["status"]), ([], "ready"))
        self.assertIsNotNone(page["next_after"])
        page = records(repository, kind="repair", after=page["next_after"])
        self.assertEqual(len(page["rows"]), 1)
        self.assertIsNone(page["next_after"])

    def test_records_rule_version_must_be_unambiguous(self):
        repository = MongoRepository({"experiment": FakeDatabase(quality_decisions=[
            decision_row(1), decision_row(2, rule="rules-v2")])})
        with self.assertRaises(Conflict):
            records(repository)
        with self.assertRaises(Conflict):
            records(repository, rule_version="rules-v9")
        self.assertEqual(records(repository, rule_version="rules-v2")["rule_version"], "rules-v2")
        with self.assertRaises(NotFound):
            records(repository, run_id="unknown")

    def test_live_records_never_return_payload_bytes(self):
        repository = MongoRepository({"live": FakeDatabase(stream_rejections=[
            {"_id": "a", "topic": "air_quality_raw", "value": b"PRIVATE", "error": "PRIVATE"}])})
        page = records(repository, scope="live", run_id=None)
        self.assertEqual(page["rows"][0]["domain"], "pm25")
        self.assertNotIn("PRIVATE", json.dumps(page))


class ReportTests(unittest.TestCase):
    EVALUATION = {
        "evaluation_version": "evaluation-v2", "comparison_id": "pc-1", "rule_version": "rules-v2",
        "checks": {}, "examples": [{"delivery_id": "SECRET", "fault": "numeric_string"}]}

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        base = Path(self.temporary.name)
        self.root = base / "reports"
        self.root.mkdir()
        (base / "pc-1.json").write_text(json.dumps(self.EVALUATION))  # outside the root
        self.reports = ReportRepository(self.root)

    def write(self, name, document):
        (self.root / name).write_text(document if isinstance(document, str) else json.dumps(document))

    def test_plain_evaluation_is_reduced_to_public_fields(self):
        self.write("pc-1.json", self.EVALUATION)
        report = self.reports.get("pc-1")
        self.assertNotIn("SECRET", json.dumps(report))
        self.assertEqual(report["series"], [])
        self.assertTrue(report["series_reason"])
        self.assertEqual([r["comparison_id"] for r in self.reports.list()], ["pc-1"])

    def test_traversal_and_links_out_of_the_directory_are_unknown(self):
        (self.root / "pc-1.json").symlink_to(Path(self.temporary.name) / "pc-1.json")
        for identity in ("../pc-1", "..", ".", "", "/etc/passwd", "a/b", "a\\b", "pc-1.json",
                         "pc-1\x00", "%2e%2e/pc-1", "pc-1\n", "pc-1"):
            with self.subTest(identity=identity), self.assertRaises(NotFound):
                self.reports.get(identity)
        self.assertEqual(self.reports.list(), [])

    def test_symlinks_inside_the_report_directory_are_readable(self):
        data_dir = self.root / "..2026_12_18"
        data_dir.mkdir()
        (data_dir / "pc-1.json").write_text(json.dumps(self.EVALUATION))
        (self.root / "..data").symlink_to(data_dir.name)
        (self.root / "pc-1.json").symlink_to("..data/pc-1.json")
        self.assertEqual(self.reports.get("pc-1")["comparison_id"], "pc-1")
        self.assertEqual([r["comparison_id"] for r in self.reports.list()], ["pc-1"])

    def test_incompatible_reports_conflict(self):
        for document in ("{", "[]", {**self.EVALUATION, "comparison_id": "other"},
                         {**self.EVALUATION, "evaluation_version": "evaluation-v9"},
                         {"kind": "comparison-report", "report_version": 9, "comparison_id": "pc-1"}):
            self.write("pc-1.json", document)
            with self.subTest(document=document), self.assertRaises(Conflict):
                self.reports.get("pc-1")

    def test_unconfigured(self):
        for root in (None, "", self.root / "absent"):
            with self.assertRaises(Unavailable):
                ReportRepository(root).list()


class DemoTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from api.demo import DemoRepository

        cls.repository = DemoRepository(NOW)

    def rows(self, station_id):
        return self.repository.history(
            scope="live", run_id=None, station_id=station_id, start=NOW - timedelta(days=8),
            end=NOW, limit=1000)

    def test_story_never_revives_the_corrected_value(self):
        from api.demo import CORRECTED

        key, seen = "2026-03-01T06:00:00Z", []
        self.repository.advance()
        self.repository.advance()
        self.repository.advance()
        for _ in range(3):
            page = self.rows(CORRECTED)
            row = next(r for r in page["rows"] if r["key"] == key)
            seen.append((row["value_ug_m3"], row["status"], row["execution"], page["generation_id"]))
            self.repository.advance()
        self.assertEqual(seen, [
            (40.0, "ready", "speed", "demo-gen-1"),
            (None, "recomputing", "speed", "demo-gen-1"),
            (None, "ready", "batch", "demo-gen-2")])

    def test_gaps_stale_empty_and_unavailable(self):
        from api.demo import EMPTY, FAILING, GAPS, STALE

        keys = {r["key"] for r in self.rows(GAPS)["rows"]}
        self.assertNotIn("2026-02-28T17:00:00Z", keys)
        self.assertEqual(self.rows(STALE)["status"], "stale")
        self.assertEqual(self.rows(EMPTY)["status"], "empty")
        with self.assertRaises(Unavailable):
            self.rows(FAILING)

    def test_comparison_covers_the_required_states(self):
        report = self.repository.reports.get(self.repository.reports.list()[0]["comparison_id"])
        self.assertIs(report["synthetic"], True)
        states = {p["state"] for s in report["series"] for p in s["points"]}
        self.assertEqual(states, {"unchanged", "repaired", "unusable", "corrected", "quarantined", "omitted"})
        for series in report["series"]:
            for point in series["points"]:
                if point["state"] in ("corrected", "omitted", "quarantined", "unusable"):
                    self.assertIsNone(point["noisy"])
                elif point["state"] == "repaired":
                    self.assertAlmostEqual(point["noisy"], point["normal"])
        corrected = [p for s in report["series"] for p in s["points"]
                     if p["state"] == "corrected" and s["variable"] == "pm25"]
        self.assertTrue(all(p["noisy_raw"] is not None for p in corrected))
        self.assertNotIn(":r", json.dumps(report["examples"]))
        self.assertTrue({"numeric_string", "malformed_payload", "correction_to_null"}
                        <= {e["fault"] for e in report["examples"]})

    def test_report_survives_the_file_repository(self):
        from api.demo import _paired_run

        with tempfile.TemporaryDirectory() as directory:
            run = _paired_run(Path(directory))
            report = build_report(run, synthetic=True)
            target = Path(directory) / "reports"
            target.mkdir()
            (target / f"{report['comparison_id']}.json").write_text(json.dumps(report))
            loaded = ReportRepository(target).get(report["comparison_id"])
        self.assertEqual(loaded["series"], report["series"])


class BoundaryTests(unittest.TestCase):
    def test_product_modules_do_not_import_evaluator_code(self):
        """Only the offline report builder and the opt-in demo may."""
        for name in ("main", "repository", "reports", "quality", "schemas", "cursors", "errors"):
            tree = ast.parse((ROOT / "api" / f"{name}.py").read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                names = ([a.name for a in node.names] if isinstance(node, ast.Import)
                         else [node.module or ""] if isinstance(node, ast.ImportFrom) else [])
                for module in names:
                    self.assertFalse(
                        module.startswith(("streaming", "collectors", "api.report_builder")),
                        f"api/{name}.py imports {module}")


if __name__ == "__main__":
    unittest.main()
