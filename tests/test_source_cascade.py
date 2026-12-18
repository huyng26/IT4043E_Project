"""WAQI source, per-city fusion (openaq > waqi > open-meteo-aq) and the cascade report."""

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import unittest
from unittest import mock

try:
    import dotenv  # noqa: F401
    import pymongo  # noqa: F401
    import requests  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest(f"collector dependencies missing ({error.name})") from None

from collectors import __main__ as cli
from collectors import scheduler as scheduler_module
from collectors import waqi
from collectors.cascade import classify
from collectors.catalog import ensure_waqi
from collectors.http import HTTPClient, Response
from collectors.scheduler import Crawler
from collectors.service import recover_pending
from collectors.settings import load_settings, waqi_settings
from collectors.storage import CollectorStore
from database import MongoDB
from database.fusion import fuse_hours, fused_station_id, priority, source_shares
from streaming.measurements import parse_measurement
from streaming.processing import prepare_record
from tests.fake_mongo import FakeDatabase

ROOT = Path(__file__).resolve().parents[1]
COLLECTED = datetime(2026, 1, 3, 5, 30, tzinfo=UTC)
LOCATION = {"location_id": "open-meteo:abc123", "latitude": 21.0, "longitude": 105.8,
            "station_ids": []}


def feed(aqi=68, iso="2026-01-03T12:00:00+07:00", geo=(21.02, 105.82), status="ok", **extra):
    data = {
        "idx": 1583, "aqi": aqi, "dominentpol": "pm25",
        "city": {"geo": list(geo), "name": "Hanoi US Embassy", "url": "https://aqicn.org/x"},
        "iaqi": {"pm25": {"v": aqi}, "pm10": {"v": 30}},
        "time": {"s": "2026-01-03 12:00:00", "tz": "+07:00", "iso": iso},
        "attributions": [{"name": "US EPA", "url": "https://airnow.gov"}],
        "forecast": {"daily": {"pm25": [{"avg": 70}]}},
        "debug": {"sync": "2026-01-03T14:01:00+09:00"},
        **extra,
    }
    return {"status": status, "data": data}


def response(payload, collected=COLLECTED, request_id="w-1", context=None):
    return Response("waqi", waqi.BASE_URL, {}, payload, json.dumps(payload), {}, collected,
                    request_id, context)


def fake_store():
    repository = MongoDB.__new__(MongoDB)
    repository.db = FakeDatabase("cascade")
    return CollectorStore(repository=repository), repository.db


class AqiConversionTests(unittest.TestCase):
    def test_breakpoints_round_trip(self):
        for aqi, concentration in ((0, 0.0), (50, 12.0), (51, 12.1), (100, 35.4),
                                   (101, 35.5), (150, 55.4), (200, 150.4), (300, 250.4),
                                   (500, 500.4)):
            self.assertEqual(waqi.aqi_to_concentration(aqi), concentration)

    def test_interpolates_inside_a_band_and_between_bands(self):
        self.assertEqual(waqi.aqi_to_concentration(68), 20.2)
        self.assertEqual(waqi.aqi_to_concentration(50.5), 12.1)

    def test_above_scale_is_null_and_invalid_rejected(self):
        self.assertIsNone(waqi.aqi_to_concentration(650))
        for bad in (-1, float("nan"), "68", True):
            with self.assertRaises(ValueError):
                waqi.aqi_to_concentration(bad)


class WaqiAdapterTests(unittest.TestCase):
    def test_hour_ending_envelope_in_micrograms(self):
        rows, data, status = waqi.adapt_feed(response(feed()), LOCATION, 25,
                                             ingested_at=COLLECTED)
        self.assertEqual((status, len(rows)), ("ok", 1))
        row = rows[0]
        # 12:00+07:00 = 05:00Z ends the hour 04:00-05:00Z.
        self.assertEqual((row["period_start"], row["period_end"]),
                         ("2026-01-03T04:00:00Z", "2026-01-03T05:00:00Z"))
        self.assertEqual((row["station_id"], row["sensor_id"], row["value"]),
                         ("waqi:1583", "1583:pm25", 20.2))
        self.assertEqual(row["provider_payload"]["aqi"], 68)
        self.assertNotIn("forecast", row["provider_payload"]["data"])
        self.assertEqual(parse_measurement(row).quality_flags, ())
        self.assertEqual(prepare_record({"topic": "air_quality_raw", "partition": 0, "offset": 0,
                                         "value": json.dumps(row)})["source"], "waqi")

    def test_revision_ignores_other_pollutants_and_forecast(self):
        one = waqi.adapt_feed(response(feed()), LOCATION, 25)[0][0]
        changed = feed()
        changed["data"]["iaqi"]["pm10"] = {"v": 99}
        changed["data"]["forecast"] = {}
        changed["data"]["debug"] = {"sync": "later"}
        two = waqi.adapt_feed(response(changed), LOCATION, 25)[0][0]
        self.assertEqual((one["event_id"], one["revision_hash"]),
                         (two["event_id"], two["revision_hash"]))

    def test_far_station_or_missing_pm25_yields_nothing(self):
        rows, _, status = waqi.adapt_feed(response(feed(geo=(22.5, 105.8))), LOCATION, 25)
        self.assertEqual(rows, [])
        self.assertIn("km away", status)
        no_pm = feed()
        del no_pm["data"]["iaqi"]["pm25"]
        self.assertEqual(waqi.adapt_feed(response(no_pm), LOCATION, 25)[2],
                         "station reports no pm25")

    def test_stamp_of_hour_in_progress_is_capped_at_last_completed_hour(self):
        # Collected 05:30Z; the station stamps 06:00Z (end of the running hour).
        rows, _, status = waqi.adapt_feed(
            response(feed(iso="2026-01-03T13:00:00+07:00")), LOCATION, 25)
        self.assertEqual(status, "ok")
        self.assertEqual(rows[0]["period_end"], "2026-01-03T05:00:00Z")
        self.assertTrue(rows[0]["provider_payload"]["time_clamped"])
        self.assertFalse(rows[0]["provider_payload"]["time_floored"])

    def test_clock_far_ahead_is_skipped_not_failed(self):
        rows, _, status = waqi.adapt_feed(
            response(feed(iso="2026-01-03T20:00:00+07:00")), LOCATION, 25)
        self.assertEqual(rows, [])
        self.assertEqual(status, "station clock 7.5 h ahead")

    def test_errors_are_rejected(self):
        for payload in ({"status": "error", "data": "Invalid key"},
                        {"status": "ok", "data": {"idx": "x"}}):
            with self.assertRaises(ValueError):
                waqi.adapt_feed(response(payload), LOCATION, 25)


class HttpSecretTests(unittest.TestCase):
    def test_query_token_is_sent_but_never_captured(self):
        captured, sent = [], {}

        class Store:
            stop_event = None

            def reserve_request(self, *_, **__):
                pass

            def capture(self, page):
                captured.append(page)

        class Result:
            status_code, headers, text = 200, {}, json.dumps(feed())

        class Session:
            def get(self, url, params, headers, timeout):
                sent.update(params)
                return Result()

        client = HTTPClient("waqi", Store(), "secret-token", session=Session(),
                            query_auth="token")
        client.get("https://api.waqi.info/feed/geo:1;2/", {}, context={"kind": "waqi"})
        self.assertEqual(sent, {"token": "secret-token"})
        self.assertNotIn("secret-token", json.dumps(captured[0].params))
        self.assertNotIn("X-API-Key", client.headers)


class FakeHTTP:
    def __init__(self, store, payload):
        self.store, self.payload, self.calls = store, payload, []

    def get(self, url, params, context=None, request_units=1):
        self.calls.append(url)
        page = response(self.payload, request_id=f"w-{len(self.calls)}", context=context)
        self.store.capture(page)
        return page

    def close(self):
        pass


class WaqiJobTests(unittest.TestCase):
    def setUp(self):
        self.store, self.db = fake_store()
        self.config = load_settings(ROOT / "config" / "collectors.json")
        self.db.weather_locations.insert_one({"_id": LOCATION["location_id"], "schema_version": 2,
                                              "latitude": 21.0, "longitude": 105.8})
        self.origin = {"_id": "openaq:7", "locality": "Hanoi", "country_code": "VN",
                       "city_id": "openaq:c", "timezone": "Asia/Bangkok", "name": "S7"}

    def test_ensure_waqi_creates_an_hourly_feed_job(self):
        self.assertEqual(ensure_waqi(self.store, self.config, LOCATION["location_id"], self.origin),
                         "waqi:open-meteo:abc123")
        job = self.db.collector_jobs.find_one({"_id": "waqi:open-meteo:abc123"})
        self.assertEqual((job["source"], job["kind"], job["payload"]["origin"]["locality"]),
                         ("waqi", "feed", "Hanoi"))

    def test_job_stages_reading_links_station_and_records_status(self):
        ensure_waqi(self.store, self.config, LOCATION["location_id"], self.origin)
        job = self.db.collector_jobs.find_one({"_id": "waqi:open-meteo:abc123"})
        http = FakeHTTP(self.store, feed())
        crawler = Crawler(self.store, self.config)
        with mock.patch.object(scheduler_module, "now", return_value=COLLECTED):
            next_run, _ = crawler.execute(job, http)
            crawler.execute(job, http)  # same reading again: one catalog message only
        self.assertEqual(next_run, COLLECTED + timedelta(hours=1))
        self.assertIn("/feed/geo:21.0;105.8/", http.calls[0])
        rows = list(self.db.collector_outbox.find({"topic": "air_quality_raw"}))
        self.assertEqual({r["envelope"]["event_id"] for r in rows}.__len__(), 1)
        station = self.db.stations.find_one({"_id": "waqi:1583"})
        self.assertEqual((station["source"], station["is_modeled"], station["locality"]),
                         ("waqi", False, "Hanoi"))
        self.assertEqual(self.db.station_weather.find_one({"_id": "waqi:1583"})
                         ["weather_location_id"], LOCATION["location_id"])
        catalog = list(self.db.collector_outbox.find({"topic": "source_catalog"}))
        self.assertEqual([c["envelope"]["record_type"] for c in catalog], ["grid_station_metadata"])
        progress = self.db.control.find_one({"_id": "waqi:open-meteo:abc123"})
        self.assertEqual((progress["status"], progress["last_period_end"]),
                         ("ok", "2026-01-03T05:00:00Z"))

    def test_recover_pending_restages_waqi(self):
        context = {"kind": "waqi", "location": LOCATION, "max_distance_km": 25}
        self.store.capture(response(feed(), context=context))
        self.assertEqual(recover_pending(self.store, "waqi"), 1)
        self.assertEqual(len(list(self.db.collector_outbox.find({"topic": "air_quality_raw"}))), 1)

    def test_settings_validation(self):
        for change in ({"enabled": 1}, {"poll_seconds": 7200}, {"max_distance_km": 0},
                       {"worker_count": 0}):
            settings = json.loads((ROOT / "config" / "collectors.json").read_text())
            settings["waqi"].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                waqi_settings(settings)

    def test_all_sources_include_waqi_only_with_a_token(self):
        with mock.patch.dict("os.environ", {"WAQI_TOKEN": "t"}):
            self.assertEqual(cli.select_sources("all", self.config),
                             ["openaq", "waqi", "open-meteo"])
        with mock.patch.dict("os.environ", {"WAQI_TOKEN": ""}):
            self.assertEqual(cli.select_sources("all", self.config), ["openaq", "open-meteo"])
        self.assertEqual(cli.select_sources("weather", self.config), ["open-meteo"])


def hour(n):
    return datetime(2026, 1, 1, n, tzinfo=UTC)


def pm(station, n, value):
    return {"key": f"pm25|{station}|{hour(n).isoformat()}", "station_id": station,
            "hour_start": hour(n), "value_ug_m3": value, "usable": value is not None}


class FusionTests(unittest.TestCase):
    def test_cascade_picks_best_usable_source_each_hour(self):
        rows = [
            pm("openaq:7", 0, 30.0), pm("waqi:1", 0, 28.0), pm("open-meteo-aq:x", 0, 20.0),
            pm("openaq:7", 1, None), pm("waqi:1", 1, 27.0), pm("open-meteo-aq:x", 1, 21.0),
            pm("open-meteo-aq:x", 2, 22.0),
            pm("openaq:7", 3, None),
        ]
        fused = fuse_hours(rows, location_id="open-meteo:x")
        self.assertEqual([(r["hour_start"].hour, r["source"], r["value_ug_m3"]) for r in fused],
                         [(0, "openaq", 30.0), (1, "waqi", 27.0), (2, "open-meteo-aq", 22.0),
                          (3, "openaq", None)])
        self.assertTrue(all(r["station_id"] == "fused:x" for r in fused))
        self.assertEqual(fused[1]["source_station_id"], "waqi:1")
        self.assertEqual(source_shares(fused), {"openaq": 1, "waqi": 1, "open-meteo-aq": 1})

    def test_identity_helpers(self):
        self.assertEqual(fused_station_id("open-meteo:abc"), "fused:abc")
        self.assertEqual(fused_station_id("hanoi"), "fused:hanoi")
        self.assertLess(priority("openaq:1"), priority("waqi:1"))
        self.assertLess(priority("open-meteo-aq:1"), priority("other:1"))


class CascadeReportTests(unittest.TestCase):
    NOW = datetime(2026, 1, 3, 6, 10, tzinfo=UTC)

    def test_classifies_each_city_by_first_fresh_tier(self):
        points = [{"location_id": loc, "name": name, "country_code": "VN", "openaq_station": None}
                  for loc, name in (("a", "Hanoi"), ("b", "Hue"), ("c", "Vinh"), ("d", "Nowhere"))]
        fresh, old = self.NOW - timedelta(hours=1), self.NOW - timedelta(hours=10)
        newest = {
            "a": {"openaq": fresh, "waqi": fresh, "open-meteo-aq": fresh},
            "b": {"openaq": old, "waqi": fresh, "open-meteo-aq": fresh},
            "c": {"openaq": None, "waqi": None, "open-meteo-aq": fresh},
            "d": {"openaq": None, "waqi": old, "open-meteo-aq": None},
        }
        report = classify(points, newest, now=self.NOW, stale_hours=3)
        self.assertEqual(report["cities_by_tier"], {
            "openaq": ["Hanoi"], "waqi": ["Hue"], "open-meteo-aq": ["Vinh"],
            "uncovered": ["Nowhere"]})
        self.assertEqual(report["summary"]["cascade_coverage_percent"], 75.0)
        self.assertEqual(report["summary"]["openaq_only_coverage_percent"], 25.0)


try:
    from fastapi.testclient import TestClient

    from api.demo import MemoryRepository, Scope
    from api.main import create_app
except (ImportError, RuntimeError):  # pragma: no cover - api extra missing
    TestClient = None


@unittest.skipIf(TestClient is None, "the api extra and httpx are not installed")
class CityHistoryApiTests(unittest.TestCase):
    def setUp(self):
        scope = Scope(generation_id="g1")
        for station in ("openaq:7", "waqi:1", "open-meteo-aq:x"):
            scope.stations.append({"station_id": station, "name": station, "country_code": "VN",
                                   "weather_location_id": "open-meteo:x"})
        rows = {"openaq:7": [(0, 30.0), (1, None)], "waqi:1": [(1, 27.0)],
                "open-meteo-aq:x": [(0, 20.0), (1, 21.0), (2, 22.0)]}
        for station, values in rows.items():
            scope.pm25[station] = [
                {**pm(station, n, v), "key": hour(n).isoformat(), "status": "ready",
                 "reason": None, "coverage": 1.0, "coverage_reason": None,
                 "observation_count": 1, "warnings": [], "execution": "batch",
                 "generation_id": "g1", "dependency_version": "1", "rule_version": "rules-v2"}
                for n, v in values]
        self.client = TestClient(create_app(MemoryRepository({None: scope}), clock=lambda: hour(5),
                                            environ={}), raise_server_exceptions=False)

    def test_city_history_fuses_member_stations(self):
        result = self.client.get("/api/v1/cities/open-meteo:x/history", params={
            "scope": "live", "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T06:00:00Z"})
        self.assertEqual(result.status_code, 200, result.text)
        data = result.json()["data"]
        self.assertEqual(data["members"], ["open-meteo-aq:x", "openaq:7", "waqi:1"])
        self.assertEqual([(r["source"], r["value_ug_m3"]) for r in data["rows"]],
                         [("openaq", 30.0), ("waqi", 27.0), ("open-meteo-aq", 22.0)])
        self.assertEqual(data["source_hours"], {"openaq": 1, "waqi": 1, "open-meteo-aq": 1})

    def test_unknown_city_is_404(self):
        result = self.client.get("/api/v1/cities/nowhere/history", params={
            "scope": "live", "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T06:00:00Z"})
        self.assertEqual(result.status_code, 404)


if __name__ == "__main__":
    unittest.main()
