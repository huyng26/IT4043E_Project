"""Modeled Open-Meteo PM2.5: adaptation, catalog wiring, scheduling, probe and gate."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

try:
    import dotenv  # noqa: F401
    import pymongo  # noqa: F401
    import requests  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest(f"collector dependencies missing ({error.name})") from None

from collectors import air_quality as aq
from collectors import air_quality_probe as probe
from collectors import scheduler as scheduler_module
from collectors.catalog import ensure_air_quality
from collectors.http import Response
from collectors.scheduler import Crawler
from collectors.service import recover_pending
from collectors.settings import air_quality_settings, daily_requests, load_settings
from collectors.storage import CollectorStore
from database import MongoDB
from database.documents import measurement_document
from streaming.measurements import parse_measurement
from streaming.processing import prepare_record
from tests.fake_mongo import FakeDatabase

ROOT = Path(__file__).resolve().parents[1]
COLLECTED = datetime(2026, 1, 3, 5, 30, tzinfo=UTC)
LOCATION = {
    "location_id": "open-meteo:abc123",
    "latitude": 21.0,
    "longitude": 105.8,
    "station_ids": [],
}


def aq_payload(start=datetime(2026, 1, 3, 0, tzinfo=UTC), hours=8, values=None):
    times = [(start + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(hours)]
    return {
        "latitude": 21.0,
        "longitude": 105.9,
        "utc_offset_seconds": 0,
        "timezone": "GMT",
        "hourly_units": {"time": "iso8601", "pm2_5": "μg/m³"},
        "hourly": {"time": times, "pm2_5": values or [10.0 + i for i in range(hours)]},
    }


def response(payload, collected=COLLECTED, request_id="aq-1", context=None):
    return Response("open-meteo", aq.BASE_URL, {}, payload, json.dumps(payload), {},
                    collected, request_id, context)


def fake_store():
    repository = MongoDB.__new__(MongoDB)
    repository.db = FakeDatabase("air_quality")
    store = CollectorStore(repository=repository)
    return store, repository.db


def config():
    settings = load_settings(ROOT / "config" / "collectors.json")
    settings["air_quality"]["enabled"] = True
    return settings


class AdaptTests(unittest.TestCase):
    def test_keeps_only_completed_hours_as_valid_pm25_events(self):
        rows = aq.adapt_air_quality(response(aq_payload()), LOCATION, "cams_global",
                                    ingested_at=COLLECTED)
        # 00:00..04:00 have ended by 05:30; 05:00 and later are still forecasts.
        self.assertEqual([r["period_start"] for r in rows],
                         [f"2026-01-03T0{h}:00:00Z" for h in range(5)])
        first = rows[0]
        self.assertEqual(first["source"], "open-meteo-aq")
        self.assertEqual(first["station_id"], "open-meteo-aq:abc123")
        self.assertEqual(first["sensor_id"], "abc123:pm2_5:cams_global")
        self.assertEqual(first["provider_payload"]["data_kind"], "modeled_air_quality")
        measurement = parse_measurement(first)
        self.assertEqual(measurement.quality_flags, ())
        self.assertEqual(measurement.value_ug_m3, 10.0)
        document = measurement_document(first)
        self.assertEqual(document["sensor_id"], "open-meteo-aq:abc123:pm2_5:cams_global")

    def test_revision_changes_with_value_but_identity_does_not(self):
        one = aq.adapt_air_quality(response(aq_payload()), LOCATION, "cams_global")[0]
        changed = aq.adapt_air_quality(
            response(aq_payload(values=[99.0] * 8)), LOCATION, "cams_global")[0]
        self.assertEqual(one["event_id"], changed["event_id"])
        self.assertNotEqual(one["revision_hash"], changed["revision_hash"])

    def test_null_values_stay_representable(self):
        values = [None] + [5.0] * 7
        row = aq.adapt_air_quality(response(aq_payload(values=values)), LOCATION,
                                   "cams_global")[0]
        self.assertIsNone(row["value"])
        self.assertIn("missing_value", parse_measurement(row).quality_flags)

    def test_rejects_malformed_responses(self):
        cases = []
        bad_offset = aq_payload()
        bad_offset["utc_offset_seconds"] = 3600
        cases.append(bad_offset)
        short = aq_payload()
        short["hourly"]["pm2_5"] = short["hourly"]["pm2_5"][:-1]
        cases.append(short)
        duplicate = aq_payload()
        duplicate["hourly"]["time"][1] = duplicate["hourly"]["time"][0]
        cases.append(duplicate)
        no_unit = aq_payload()
        del no_unit["hourly_units"]["pm2_5"]
        cases.append(no_unit)
        for payload in cases:
            with self.assertRaises(ValueError):
                aq.adapt_air_quality(response(payload), LOCATION, "cams_global")

    def test_request_uses_explicit_domain_and_no_forecast(self):
        params = aq.request_params(LOCATION, {"domain": "cams_global", "past_days": 3})
        self.assertEqual((params["domains"], params["past_days"], params["forecast_days"]),
                         ("cams_global", 3, 1))
        archive = aq.request_params(LOCATION, {"domain": "cams_global", "past_days": 3},
                                    start_date="2025-01-01", end_date="2025-01-31")
        self.assertNotIn("past_days", archive)
        self.assertEqual(archive["start_date"], "2025-01-01")


class ProcessingTests(unittest.TestCase):
    def record(self, topic, envelope):
        return {"topic": topic, "partition": 0, "offset": 1,
                "value": json.dumps(envelope).encode()}

    def test_stream_accepts_modeled_measurement_and_station(self):
        row = aq.adapt_air_quality(response(aq_payload()), LOCATION, "cams_global")[0]
        self.assertEqual(prepare_record(self.record("air_quality_raw", row))["source"],
                         "open-meteo-aq")
        station = aq.modeled_station(LOCATION, "cams_global", {"locality": "Hanoi"})
        catalog = {"schema_version": 1, "source": "collector",
                   "record_type": "grid_station_metadata", "provider_payload": station,
                   "collected_at": "2026-01-03T00:00:00Z", "ingested_at": "2026-01-03T00:00:00Z"}
        prepare_record(self.record("source_catalog", catalog))

    def test_stream_rejects_unknown_pm25_source(self):
        row = aq.adapt_air_quality(response(aq_payload()), LOCATION, "cams_global")[0]
        row = {**row, "source": "tomorrow", "station_id": "tomorrow:1"}
        with self.assertRaisesRegex(ValueError, "air-quality source"):
            prepare_record(self.record("air_quality_raw", row))

    def test_modeled_station_must_be_source_qualified(self):
        station = aq.modeled_station(LOCATION, "cams_global")
        station["station_id"] = "openaq:1"
        catalog = {"schema_version": 1, "source": "collector",
                   "record_type": "grid_station_metadata", "provider_payload": station,
                   "collected_at": "2026-01-03T00:00:00Z", "ingested_at": "2026-01-03T00:00:00Z"}
        with self.assertRaisesRegex(ValueError, "source-qualified"):
            prepare_record(self.record("source_catalog", catalog))


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.store, self.db = fake_store()
        self.config = config()
        self.db.weather_locations.insert_one(
            {"_id": LOCATION["location_id"], "schema_version": 2,
             "latitude": 21.0, "longitude": 105.8})
        self.origin = {"_id": "openaq:7", "name": "Station 7", "locality": "Hanoi",
                       "country_code": "VN", "city_id": "openaq:city", "timezone": "Asia/Bangkok"}

    def test_creates_station_mapping_job_and_one_catalog_message(self):
        job = ensure_air_quality(self.store, self.config, LOCATION["location_id"], self.origin)
        ensure_air_quality(self.store, self.config, LOCATION["location_id"], self.origin)
        self.assertEqual(job, "air_quality:open-meteo:abc123")
        station = self.db.stations.find_one({"_id": "open-meteo-aq:abc123"})
        self.assertEqual((station["source"], station["locality"], station["parameter_names"],
                          station["is_mobile"]), ("open-meteo-aq", "Hanoi", ["pm25"], False))
        self.assertEqual(station["name"], "Hanoi (modeled PM2.5)")
        mapping = self.db.station_weather.find_one({"_id": "open-meteo-aq:abc123"})
        self.assertEqual(mapping["weather_location_id"], LOCATION["location_id"])
        sensor = self.db.sensors.find_one({"_id": "open-meteo-aq:abc123:pm2_5:cams_global"})
        self.assertEqual(sensor["expected_period_seconds"], 3600)
        jobs = list(self.db.collector_jobs.find({"kind": "air_quality"}))
        self.assertEqual([(j["source"], j["payload"]) for j in jobs],
                         [("open-meteo", {"location_id": LOCATION["location_id"]})])
        catalog = [row for row in self.db.collector_outbox.find({"topic": "source_catalog"})]
        self.assertEqual(len(catalog), 1)
        self.assertEqual(catalog[0]["envelope"]["record_type"], "grid_station_metadata")

    def test_disabled_does_nothing(self):
        self.config["air_quality"]["enabled"] = False
        self.assertIsNone(ensure_air_quality(self.store, self.config, LOCATION["location_id"]))
        self.assertEqual(list(self.db.collector_jobs.find({})), [])


class FakeHTTP:
    def __init__(self, store, payload, collected=COLLECTED):
        self.store, self.payload, self.collected = store, payload, collected
        self.calls = []

    def get(self, url, params, context=None, request_units=1):
        self.calls.append(dict(params))
        page = response(self.payload, self.collected, f"aq-{len(self.calls)}", context)
        self.store.capture(page)
        return page

    def close(self):
        pass


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        self.store, self.db = fake_store()
        self.config = config()
        self.db.weather_locations.insert_one(
            {"_id": LOCATION["location_id"], "schema_version": 2,
             "latitude": 21.0, "longitude": 105.8})
        self.crawler = Crawler(self.store, self.config)

    def job(self, kind="air_quality", **payload):
        return {"_id": f"{kind}:{LOCATION['location_id']}", "kind": kind,
                "payload": {"location_id": LOCATION["location_id"], **payload},
                "checkpoint": {}}

    def test_poll_stages_completed_hours_and_records_progress(self):
        http = FakeHTTP(self.store, aq_payload())
        with mock.patch.object(scheduler_module, "now", return_value=COLLECTED):
            next_run, checkpoint = self.crawler.execute(self.job(), http)
        self.assertEqual(checkpoint, {})
        self.assertEqual(next_run, COLLECTED + timedelta(seconds=21600))
        rows = list(self.db.collector_outbox.find({"topic": "air_quality_raw"}))
        self.assertEqual(len(rows), 5)
        self.assertTrue(all(r["key"] == "open-meteo-aq:abc123" for r in rows))
        self.assertEqual(self.db.control.find_one({"_id": self.job()["_id"]})["records"], 5)
        self.assertEqual(http.calls[0]["past_days"], 3)

    def test_gap_widens_the_window_so_hours_are_refilled(self):
        self.db.control.insert_one({"_id": self.job()["_id"],
                                    "completed_until": COLLECTED - timedelta(days=10)})
        http = FakeHTTP(self.store, aq_payload())
        with mock.patch.object(scheduler_module, "now", return_value=COLLECTED):
            self.crawler.execute(self.job(), http)
        self.assertEqual(http.calls[0]["past_days"], 11)

    def test_backfill_walks_the_archive_in_month_chunks(self):
        start, end = datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 2, 15, tzinfo=UTC)
        job = self.job("air_quality_backfill", start=start, end=end)
        http = FakeHTTP(self.store, aq_payload(start=start, hours=4),
                        collected=datetime(2026, 1, 3, tzinfo=UTC))
        _, checkpoint = self.crawler.execute(job, http)
        self.assertEqual(checkpoint, {"cursor": start + timedelta(days=31)})
        self.assertEqual((http.calls[0]["start_date"], http.calls[0]["end_date"]),
                         ("2025-01-01", "2025-01-31"))
        job["checkpoint"] = checkpoint
        _, checkpoint = self.crawler.execute(job, http)
        self.assertEqual(checkpoint, {"cursor": end, "complete": True})
        self.assertEqual(http.calls[1]["end_date"], "2025-02-14")

    def test_recover_pending_restages_a_captured_response(self):
        context = {"kind": "air_quality", "location": LOCATION, "domain": "cams_global"}
        self.store.capture(response(aq_payload(), context=context))
        self.assertEqual(recover_pending(self.store, "open-meteo"), 1)
        self.assertEqual(len(list(self.db.collector_outbox.find({"topic": "air_quality_raw"}))), 5)

    def test_worker_count_includes_air_quality_workers(self):
        seen = {}

        class Pool:
            def __init__(self, max_workers):
                seen["workers"] = max_workers

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def submit(self, *_):
                return mock.Mock()

        with (mock.patch.object(scheduler_module, "ThreadPoolExecutor", Pool),
              mock.patch.object(self.crawler, "bootstrap")):
            self.crawler.run(["open-meteo"])
        self.assertEqual(seen["workers"], 2)


class SettingsTests(unittest.TestCase):
    def base(self):
        return deepcopy(json.loads((ROOT / "config" / "collectors.json").read_text()))

    def test_defaults_fill_a_missing_section(self):
        settings = self.base()
        del settings["air_quality"]
        section = air_quality_settings(settings)
        self.assertEqual((section["enabled"], section["domain"]), (False, "cams_global"))

    def test_rejects_invalid_values(self):
        for change in ({"enabled": "yes"}, {"domain": "gfs"}, {"past_days": 0},
                       {"past_days": 93}, {"poll_seconds": 3 * 86400}, {"worker_count": 0}):
            settings = self.base()
            settings["air_quality"].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                air_quality_settings(settings)

    def test_requires_weather_grid(self):
        settings = self.base()
        settings["weather"]["enabled"] = False
        with self.assertRaisesRegex(ValueError, "weather"):
            air_quality_settings(settings)

    def test_daily_requests_counts_both_open_meteo_jobs(self):
        settings = self.base()
        air_quality_settings(settings)
        self.assertEqual(daily_requests(settings, 10), 10 * 8 + 10 * 4)

    def test_load_settings_accepts_the_shipped_config(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "collectors.json"
            path.write_text(json.dumps(self.base()))
            self.assertTrue(load_settings(path)["air_quality"]["enabled"])


class GateTests(unittest.TestCase):
    HOURS = [datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=i) for i in range(100)]

    def test_compare_series_statistics(self):
        reference = {h: 10.0 + i % 24 for i, h in enumerate(self.HOURS)}
        candidate = {h: v * 1.1 for h, v in reference.items()}
        result = aq.compare_series(reference, candidate)
        self.assertEqual(result["paired_hours"], 100)
        self.assertAlmostEqual(result["pearson_r"], 1.0)
        self.assertAlmostEqual(result["relative_bias"], 0.1)
        self.assertTrue(aq.passes_gate(result))

    def test_gate_fails_on_bias_and_abstains_on_little_overlap(self):
        reference = {h: 10.0 + i % 24 for i, h in enumerate(self.HOURS)}
        biased = {h: v * 2 for h, v in reference.items()}
        self.assertFalse(aq.passes_gate(aq.compare_series(reference, biased)))
        few = dict(list(reference.items())[:10])
        self.assertIsNone(aq.passes_gate(aq.compare_series(few, few)))
        self.assertEqual(aq.compare_series({}, {})["paired_hours"], 0)

    def test_series_report_counts_missing_and_negative_hours(self):
        times = [h.strftime("%Y-%m-%dT%H:%M") for h in self.HOURS[:5]]
        report = aq.series_report(times, [1.0, None, -2.0, 3.0, 4.0],
                                  self.HOURS[0], self.HOURS[6])
        self.assertEqual((report["expected_hours"], report["present_hours"],
                          report["missing_hours"], report["negative_values"]), (6, 4, 2, 1))


class ProbeTests(unittest.TestCase):
    END = datetime(2026, 1, 4, tzinfo=UTC)

    def fetch(self, values):
        def call(point, domain, past_days):
            self.assertEqual(domain, "cams_global")
            return aq_payload(start=self.END - timedelta(hours=72), hours=72, values=values)
        return call

    def test_probe_reports_completeness_and_comparison(self):
        points = [{"location_id": "p1", "name": "Hanoi", "country_code": "VN",
                   "latitude": 21.0, "longitude": 105.8, "station_id": "openaq:7"}]
        values = [20.0 + (i % 24) for i in range(72)]
        start = self.END - timedelta(hours=72)
        reference = {start + timedelta(hours=i): v * 1.05 for i, v in enumerate(values)}
        report = probe.run_probe(points, self.fetch(values), hours=72, end=self.END,
                                 reference_for=lambda *_: reference)
        row = report["points"][0]
        self.assertEqual((row["status"], row["completeness_percent"]), ("ok", 100.0))
        self.assertTrue(row["gate"])
        self.assertGreater(row["grid_distance_km"], 0)
        self.assertEqual(report["summary"]["gate_pass"], 1)
        self.assertIn("good enough", report["summary"]["verdict"])

    def test_probe_survives_a_failing_point(self):
        def broken(*_):
            raise requests.ConnectionError("offline")

        report = probe.run_probe([{"location_id": "p", "name": "X", "latitude": 1.0,
                                   "longitude": 2.0}], broken, hours=24, end=self.END)
        self.assertEqual(report["summary"]["errors"], 1)
        self.assertIn("undecided", report["summary"]["verdict"])

    def test_load_points_validates_coordinates(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "cities.json"
            path.write_text(json.dumps([{"name": "Hanoi", "latitude": 21.0, "longitude": 105.8}]))
            self.assertEqual(probe.load_points(path)[0]["name"], "Hanoi")
            path.write_text(json.dumps([{"name": "Bad", "latitude": 91, "longitude": 0}]))
            with self.assertRaises(ValueError):
                probe.load_points(path)


if __name__ == "__main__":
    unittest.main()
