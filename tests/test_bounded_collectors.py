"""Run the bounded CLI against in-memory MongoDB and scripted provider responses."""

from contextlib import redirect_stdout
from datetime import UTC, datetime
from io import StringIO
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

from collectors import __main__ as cli
from collectors.http import Response, SourceHTTPError
from collectors.settings import load_settings
from collectors.storage import CollectorStore
from database import MongoDB
from tests.fake_mongo import FakeDatabase
from tests.test_pipeline_contracts import PARAMETER, measurement_row, weather_payload


ROOT = Path(__file__).resolve().parents[1]
COLLECTED = datetime(2026, 1, 3, tzinfo=UTC)


def station(location_id, sensor_ids, *, mobile=False, coordinates=None):
    return {"id": location_id, "isMobile": mobile,
            "coordinates": coordinates or {"latitude": 21.001, "longitude": 105.801},
            "sensors": [{"id": sensor_id, "parameter": PARAMETER} for sensor_id in sensor_ids]}


class SourceFixture:
    def __init__(self, source, store, routes):
        self.source, self.store, self.routes = source, store, routes
        self.calls = []
        self.requests = 0

    def get(self, url, params, context=None, request_units=1):
        path = url.split("/v3/", 1)[-1] if self.source == "openaq" else "forecast"
        self.calls.append((path, params))
        self.requests += 1
        result = self.routes[path]
        if callable(result):
            result = result(params)
        body = ({"results": result} if self.source == "openaq" else result)
        page = Response(self.source, url, params, body, json.dumps(body), {}, COLLECTED,
                        f"{self.source}-{self.requests}", context)
        self.store.capture(page)
        return page

    def close(self):
        pass


class BoundedCollectorTests(unittest.TestCase):
    def setUp(self):
        repository = MongoDB.__new__(MongoDB)
        repository.db = FakeDatabase("bounded_collectors")
        self.store = CollectorStore(repository=repository)
        self.store.initialize = mock.Mock()
        self.store.close = mock.Mock()
        self.db = repository.db
        self.config = load_settings(ROOT / "config" / "collectors.json")
        self.config["openaq"]["window_hours"] = 1
        self.profile = {
            "schema_version": 1, "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T02:00:00Z",
            "stations": [{"station_id": "openaq:7", "sensor_ids": ["openaq:42"]}],
        }
        self.aq = SourceFixture("openaq", self.store, {
            "locations/7": [station(7, [42, 99])],
            "sensors/42/measurements": [],
        })
        self.weather = SourceFixture("open-meteo", self.store, {"forecast": weather_payload()})

    def run_collector(self):
        def http_for(source, *_):
            return {"openaq": self.aq, "open-meteo": self.weather}[source]

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "profile.json"
            path.write_text(json.dumps(self.profile))
            stdout = StringIO()
            with (mock.patch.object(cli, "load_settings", return_value=self.config),
                  mock.patch.object(cli, "now", return_value=COLLECTED),
                  mock.patch.object(cli, "Store", return_value=self.store) as store_factory,
                  mock.patch.object(cli, "HTTPClient", side_effect=http_for),
                  mock.patch.dict("os.environ", {"OPENAQ_API_KEY": "local-test-key"}), redirect_stdout(stdout)):
                self.store_factory = store_factory
                result = cli.main(["collect-bounded", "--profile", str(path)])
            return result, json.loads(stdout.getvalue()) if stdout.getvalue() else None

    def test_cli_reads_only_selected_sensors_and_deduplicates_weather_grid(self):
        self.profile["stations"].append({"station_id": "openaq:8", "sensor_ids": ["openaq:43"]})
        self.aq.routes.update({"locations/8": [station(8, [43])], "sensors/43/measurements": []})
        self.aq.routes["sensors/42/measurements"] = lambda params: [
            measurement_row() if params["datetime_from"].endswith("T00:00:00Z") else {
                **measurement_row(), "period": {"datetimeFrom": {"utc": params["datetime_from"]},
                                                "datetimeTo": {"utc": params["datetime_to"]}},
            },
        ]

        code, output = self.run_collector()

        self.assertEqual((code, output["status"]), (0, "complete"))
        self.assertEqual([path for path, _ in self.aq.calls], [
            "locations/7", "sensors/42/measurements", "sensors/42/measurements",
            "locations/8", "sensors/43/measurements", "sensors/43/measurements",
        ])
        requests = [params for path, params in self.aq.calls if path == "sensors/42/measurements"]
        self.assertEqual([params["datetime_to"] for params in requests], [
            "2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z",
        ])
        self.assertEqual([(row["sensor_id"], row["records"], row["windows"]) for row in output["selected"]],
                         [("openaq:42", 2, 2), ("openaq:43", 0, 2)])
        self.assertEqual(len(self.weather.calls), 1)
        self.assertEqual(output["weather"][0]["station_ids"], ["openaq:7", "openaq:8"])
        self.assertEqual(output["weather"][0]["records_in_pm25_window"], 2)
        self.assertEqual(self.db.collector_outbox.count_documents({"topic": "air_quality_raw"}), 2)
        self.assertEqual(self.db.collector_outbox.count_documents({"topic": "weather_raw"}), 2)
        self.assertEqual(self.db.collector_jobs.count_documents({}), 0)

    def test_partial_output_explains_exclusions_and_resumes_failed_window(self):
        self.profile["stations"][0]["sensor_ids"].append("openaq:77")
        self.profile["stations"].append({"station_id": "openaq:8", "sensor_ids": ["openaq:43"]})
        self.aq.routes["locations/8"] = [station(8, [43], mobile=True)]

        def fail_second_window(params):
            if params["datetime_from"] == "2026-01-01T01:00:00Z":
                raise SourceHTTPError("openaq", 503)
            return []

        self.aq.routes["sensors/42/measurements"] = fail_second_window
        code, report = self.run_collector()
        self.assertEqual((code, report["status"]), (1, "partial"))
        self.assertEqual([row["reason"] for row in report["excluded"]], [
            "sensor is absent from the selected station", "station is not confirmed stationary",
        ])
        self.assertEqual(report["backlogged"][0]["completed_until"], "2026-01-01T01:00:00Z")

        self.aq.calls.clear()
        self.aq.routes["sensors/42/measurements"] = []
        code, resumed = self.run_collector()
        self.assertEqual(code, 1)  # The requested sources still include the exclusions above.
        self.assertEqual(resumed["backlogged"], [])
        requests = [params for path, params in self.aq.calls if path == "sensors/42/measurements"]
        self.assertEqual([params["datetime_from"] for params in requests], ["2026-01-01T01:00:00Z"])

    def test_invalid_profile_stops_before_opening_storage(self):
        self.profile["stations"] = []
        self.assertEqual(self.run_collector(), (1, None))
        self.store_factory.assert_not_called()

    def test_report_separates_sensor_exclusions_from_missing_weather(self):
        catalog = station(7, [42, 44, 45], coordinates={"latitude": None, "longitude": None})
        catalog["sensors"][1]["parameter"] = {**PARAMETER, "name": "o3"}
        catalog["sensors"][2]["parameter"] = {**PARAMETER, "units": "ppm"}
        self.aq.routes["locations/7"] = [catalog]
        self.profile["stations"][0]["sensor_ids"] = ["openaq:42", "openaq:44", "openaq:45"]

        code, report = self.run_collector()

        self.assertEqual(code, 1)
        self.assertEqual([row["sensor_id"] for row in report["selected"]], ["openaq:42"])
        self.assertEqual([row["reason"] for row in report["excluded"]], [
            "sensor does not report PM2.5", "sensor unit is missing or unsupported for PM2.5",
        ])
        self.assertEqual(report["backlogged"][0]["reason"], "station has no valid weather mapping")
        self.assertEqual(self.weather.calls, [])
