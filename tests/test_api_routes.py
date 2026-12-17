"""P6 HTTP contract tests; skipped without the ``api`` extra and httpx."""

import json
import logging
import sys
import unittest
import warnings
from unittest import mock

from api.repository import MongoRepository

try:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        from fastapi.testclient import TestClient

    from api import fixtures
    from api.demo import DemoRepository, MemoryReports, MemoryRepository, Scope, live_scope
    from api.main import create_app
except (ImportError, RuntimeError) as error:  # TestClient raises RuntimeError without httpx
    raise unittest.SkipTest("the api extra and httpx are not installed") from error

NOW = fixtures.NOW
WINDOW = {"start": "2026-02-28T12:00:00Z", "end": "2026-03-01T12:00:00Z"}
HISTORY = "/api/v1/stations/demo:1/history"


class FailingRepository:
    """Every read fails the way an unexpected bug would."""

    demo = False

    def __getattr__(self, name):
        def fail(**_):
            raise RuntimeError("secret internal detail")
        return fail


class ApiTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.template = DemoRepository(NOW)

    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.repository = MemoryRepository(self.template.scopes)
        self.repository.scopes[None] = live_scope(NOW, 0)
        self.reports = self.template.reports
        self.client = self.make(self.repository, self.reports)
        self.comparison = self.reports.list()[0]["comparison_id"]
        self.noisy = {"scope": "experiment", "run_id": f"{self.comparison}-noisy"}

    def make(self, repository, reports=None):
        return TestClient(create_app(repository, reports, clock=lambda: NOW, environ={}),
                          raise_server_exceptions=False)

    def get(self, url, status=200, **params):
        response = self.client.get(url, params={"scope": "live", **params})
        self.assertEqual(response.status_code, status, response.text)
        return response.json()

    def error(self, url, status, code, **params):
        self.assertEqual(self.get(url, status, **params)["error"]["code"], code)


class ScopeTests(ApiTestCase):
    def test_scope_and_run_are_validated(self):
        for url in ("/api/v1/stations", "/api/v1/quality/summary", "/api/v1/quality/records"):
            self.assertEqual(self.client.get(url).status_code, 422)
            self.error(url, 400, "run_id_required", scope="experiment")
            self.error(url, 400, "run_id_not_allowed", run_id="x")
            self.error(url, 404, "unknown_run", scope="experiment", run_id="x")
            self.error(url, 422, "validation_error", scope="other")

    def test_experiment_never_falls_back_to_live(self):
        self.error(HISTORY, 404, "unknown_station", **self.noisy, **WINDOW)
        live = {s["station_id"] for s in self.get("/api/v1/stations")["data"]}
        experiment = {s["station_id"] for s in self.get("/api/v1/stations", **self.noisy)["data"]}
        self.assertTrue(live and experiment)
        self.assertFalse(live & experiment)

    def test_run_metadata_is_resolved_by_the_server(self):
        run = self.get("/api/v1/quality/summary", **self.noisy)["meta"]["run"]
        self.assertEqual((run["mode"], run["comparison_id"]), ("noisy", self.comparison))


class BoundTests(ApiTestCase):
    def test_window(self):
        ok = {"start": "2026-01-01T00:00:00Z", "end": "2026-04-01T00:00:00Z"}
        self.get(HISTORY, **ok)  # exactly 90 days
        for params, status in (
            ({"start": ok["start"], "end": "2026-04-01T00:00:01Z"}, 400),
            ({"start": ok["end"], "end": ok["start"]}, 400),
            ({"start": ok["start"], "end": ok["start"]}, 400),
            ({"start": "2026-01-01T00:00:00", "end": ok["end"]}, 422),
            ({"start": "0001-01-01T00:00:00+14:00", "end": ok["end"]}, 400),
            ({"start": ok["start"]}, 422),
        ):
            with self.subTest(params=params):
                self.get(HISTORY, status, **params)
        self.error("/api/v1/quality/summary", 400, "invalid_window", start=ok["start"])

    def test_page_size(self):
        for limit, status in ((0, 422), (1, 200), (1000, 200), (1001, 422)):
            self.get(HISTORY, status, **WINDOW, limit=limit)

    def test_horizon(self):
        for horizon, status in ((0, 422), (1, 200), (24, 200), (25, 422)):
            self.get("/api/v1/forecasts", status, station_id="demo:1", horizon=horizon)

    def test_rejected_input_is_not_echoed(self):
        body = self.get(HISTORY, 422, start="<script>", end=WINDOW["end"])
        self.assertNotIn("script", json.dumps(body))


class CursorTests(ApiTestCase):
    def test_pages_join_into_the_whole_window(self):
        whole = self.get(HISTORY, **WINDOW, limit=1000)
        self.assertEqual(len(whole["data"]), 24)
        rows, cursor = [], None
        while True:
            page = self.get(HISTORY, **WINDOW, limit=7, **({"cursor": cursor} if cursor else {}))
            rows += page["data"]
            cursor = page["page"]["next_cursor"]
            if cursor is None:
                break
        self.assertEqual(rows, whole["data"])

    def test_every_paged_route_pages(self):
        for url, params in (
            ("/api/v1/stations", {}),
            ("/api/v1/weather", {"location_id": "demo-grid:1", **WINDOW}),
            ("/api/v1/quality/records", {**self.noisy}),
        ):
            first = self.get(url, limit=1, **params)
            second = self.get(url, limit=1, **params, cursor=first["page"]["next_cursor"])
            self.assertNotEqual(first["data"], second["data"])

    def test_foreign_and_malformed_cursors(self):
        cursor = self.get(HISTORY, **WINDOW, limit=2)["page"]["next_cursor"]
        self.error("/api/v1/stations/demo:2/history", 400, "cursor_mismatch", **WINDOW, cursor=cursor)
        self.error(HISTORY, 400, "cursor_mismatch", start=WINDOW["start"],
                   end="2026-03-01T11:00:00Z", cursor=cursor)
        self.error(HISTORY, 400, "invalid_cursor", **WINDOW, cursor="???")

    def test_cursor_is_rejected_after_a_new_generation(self):
        cursor = self.get(HISTORY, **WINDOW, limit=2)["page"]["next_cursor"]
        self.repository.scopes[None] = live_scope(NOW, 2)
        self.error(HISTORY, 409, "generation_changed", **WINDOW, cursor=cursor)


class SemanticsTests(ApiTestCase):
    def test_demo_station_query_matches_city_with_country_filter(self):
        station = self.repository.scopes[None].stations[0]
        station["locality"] = "West Lake"
        url = "/api/v1/stations"
        matching = self.get(url, query="west l", country=station["country_code"])["data"]
        self.assertEqual([row["station_id"] for row in matching], [station["station_id"]])
        self.assertEqual(self.get(url, query="west l", country="JP")["data"], [])

    def test_null_correction_and_provenance(self):
        def row():
            body = self.get(HISTORY, **WINDOW)
            return body["meta"], next(r for r in body["data"] if r["hour_start"] == "2026-03-01T06:00:00Z")

        meta, hour = row()
        self.assertEqual((hour["value_ug_m3"], hour["execution"], hour["generation_id"]), (40.0, "speed", None))
        self.assertEqual(meta["execution"], ["batch", "speed"])
        self.repository.scopes[None] = live_scope(NOW, 1)
        meta, hour = row()
        self.assertEqual((meta["status"], hour["status"], hour["value_ug_m3"]), ("recomputing", "recomputing", None))
        self.assertTrue(meta["reason"])
        self.repository.scopes[None] = live_scope(NOW, 2)
        meta, hour = row()
        self.assertEqual((hour["value_ug_m3"], hour["usable"], hour["execution"]), (None, False, "batch"))
        self.assertTrue(hour["reason"])

    def test_latest_observation_differs_from_latest_usable(self):
        scope = self.repository.scopes[None]
        scope.pm25["demo:1"][-1].update(value_ug_m3=None, usable=False, reason="missing_value")
        body = self.get("/api/v1/stations/demo:1/latest")
        self.assertEqual(body["data"]["latest_observation"]["hour_start"], "2026-03-01T11:00:00Z")
        self.assertIsNone(body["data"]["latest_observation"]["value_ug_m3"])
        self.assertEqual(body["data"]["latest_usable"]["hour_start"], "2026-03-01T10:00:00Z")
        # The age counts from the period end (12:00), not its start.
        self.assertEqual(body["meta"]["source_age_seconds"], 20 * 60)

    def test_empty_window_is_not_an_error(self):
        body = self.get(HISTORY, start="2020-01-01T00:00:00Z", end="2020-01-02T00:00:00Z")
        self.assertEqual((body["meta"]["status"], body["data"]), ("empty", []))
        self.assertIsNone(body["meta"]["source_age_seconds"])
        self.assertTrue(body["meta"]["source_age_reason"])

    def test_unknown_coverage_is_null_with_a_reason_and_zero_is_zero(self):
        row = self.get("/api/v1/stations/demo:3/latest")["data"]["latest_usable"]
        self.assertIsNone(row["coverage"])
        self.assertTrue(row["coverage_reason"])
        rows = self.get("/api/v1/stations/demo:2/history", **{**WINDOW, "start": "2026-02-28T00:00:00Z"})["data"]
        self.assertEqual(next(r for r in rows if r["reason"])["coverage"], 0.0)

    def test_missing_hours_have_no_row(self):
        hours = [r["hour_start"] for r in self.get("/api/v1/stations/demo:2/history", **WINDOW)["data"]]
        self.assertNotIn("2026-02-28T17:00:00Z", hours)
        self.assertEqual(len(hours), 21)

    def test_future_weather_has_fetch_age_and_lead_time(self):
        body = self.get("/api/v1/weather", location_id="demo-grid:1",
                        start="2026-03-02T00:00:00Z", end="2026-03-02T02:00:00Z")
        self.assertEqual(body["meta"]["source_age_seconds"], 2 * 3600 + 20 * 60)
        self.assertEqual(body["data"][0]["lead_time_seconds"], 14 * 3600)

    def test_weather_availability_cutoff(self):
        rows = self.get("/api/v1/weather", location_id="demo-grid:1", **WINDOW,
                        available_before="2026-03-01T00:00:00Z")["data"]
        self.assertTrue(rows)
        self.assertTrue(all(r["available_at"] < "2026-03-01" for r in rows))

    def test_forecasts_are_honestly_unavailable(self):
        for url, data in (("/api/v1/forecasts", []), ("/api/v1/models/m/metrics", None)):
            body = self.get(url, station_id="demo:1")
            self.assertEqual((body["meta"]["status"], body["data"]), ("unavailable", data))
            self.assertIn("P7", body["meta"]["reason"])

    def test_unknown_resources(self):
        self.error("/api/v1/stations/nope/latest", 404, "unknown_station")
        self.error("/api/v1/comparisons/nope", 404, "unknown_comparison")
        self.error("/api/v1/nope", 404, "not_found")

    def test_extra_resolver_fields_never_leave_the_api(self):
        self.repository.scopes[None].pm25["demo:1"][-1]["expected_fault"] = "LEAK"
        self.assertNotIn("LEAK", json.dumps(self.get(HISTORY, **WINDOW)))


class QualityTests(ApiTestCase):
    def test_repairs_and_quarantines(self):
        for kind in ("repair", "quarantine", "flag"):
            rows = self.get("/api/v1/quality/records", **self.noisy, kind=kind)["data"]
            self.assertTrue(rows)
            self.assertTrue(all(kind in r["kinds"] for r in rows))

    def test_product_routes_carry_no_evaluator_labels(self):
        bodies = [
            self.get("/api/v1/quality/records", **self.noisy, limit=1000),
            self.get("/api/v1/quality/summary", **self.noisy),
            self.get("/api/v1/stations/openaq:demo-1/history", **self.noisy,
                     start="2026-01-01T00:00:00Z", end="2026-01-03T00:00:00Z"),
        ]
        text = json.dumps(bodies)
        for label in ("delivery_id", "numeric_string\"", "malformed_payload", "correction_to_null",
                      "\"expected\"", "duplicate_of", "mutation", "omitted"):
            self.assertFalse(label in text, label)

    def test_rule_version_conflict(self):
        self.error("/api/v1/quality/records", 409, "rule_version_mismatch", **self.noisy, rule_version="x")
        self.error(f"/api/v1/comparisons/{self.comparison}", 409, "rule_version_mismatch", rule_version="x")

    def test_normal_and_noisy_share_one_comparison(self):
        body = self.get(f"/api/v1/comparisons/{self.comparison}")["data"]
        self.assertEqual(set(body["runs"]), {"normal", "noisy"})
        self.assertNotEqual(body["corruption"]["selected_fraction"], body["corruption"]["effective_fraction"])
        self.assertNotIn("examples", body["evaluation"])


class FailureTests(ApiTestCase):
    def test_missing_serving_resolver(self):
        class Database:
            def __getattr__(self, name):
                return self

            def command(self, _):
                return {"ok": 1}

            def find_one(self, _):
                return {"_id": "demo:1"}

        self.client = self.make(MongoRepository({"live": Database()}))
        with mock.patch.dict(sys.modules, {"database.serving": None}):
            ready = self.client.get("/health/ready")
            self.assertEqual((ready.status_code, ready.json()["status"]), (503, "unavailable"))
            self.error(HISTORY, 503, "unavailable", **WINDOW)
            self.error("/api/v1/quality/summary", 503, "unavailable")
        self.assertEqual(self.client.get("/health/live").status_code, 200)

    def test_only_the_experiment_missing_is_degraded(self):
        repository = MemoryRepository({None: Scope()})
        repository.readiness = lambda: {"live_database": {"ok": True, "reason": None},
                                        "experiment_database": {"ok": False, "reason": "not configured"}}
        response = self.make(repository, MemoryReports([])).get("/health/ready")
        self.assertEqual((response.status_code, response.json()["status"]), (200, "degraded"))

    def test_unavailable_station(self):
        self.error("/api/v1/stations/demo:5/latest", 503, "unavailable")

    def test_reports_not_configured(self):
        self.client = self.make(self.repository)
        self.error("/api/v1/comparisons", 503, "reports_unavailable")

    def test_unexpected_errors_are_sanitized(self):
        self.client = self.make(FailingRepository())
        for params in ({}, {"scope": "experiment", "run_id": "r"}):
            body = self.get("/api/v1/stations", 500, **params)
            self.assertNotIn("secret", json.dumps(body))

    def test_demo_is_never_the_default(self):
        app = create_app(environ={}, clock=lambda: NOW)
        self.assertNotIn("/api/v1/demo", {getattr(r, "path", None) for r in app.routes})
        self.assertEqual(self.client.post("/api/v1/demo/advance").status_code, 404)
        self.assertFalse(self.get("/api/v1/stations")["meta"]["demo"])

    def test_default_mongo_client_is_owned_by_the_application_lifespan(self):
        try:
            import pymongo
        except ImportError:
            self.skipTest("pymongo is not installed")

        clients = [mock.MagicMock(), mock.MagicMock()]
        with mock.patch.object(pymongo, "MongoClient", side_effect=clients) as create_client:
            app = create_app(environ={}, clock=lambda: NOW)
            create_client.assert_not_called()
            for count, mongo_client in enumerate(clients, start=1):
                with TestClient(app) as client:
                    self.assertEqual(create_client.call_count, count)
                    self.assertEqual(client.get("/health/ready").status_code, 200)
                    mongo_client.close.assert_not_called()
                mongo_client.close.assert_called_once_with()

    def test_demo_mode_labels_every_response(self):
        client = TestClient(create_app(environ={"API_DEMO_MODE": "1"}, clock=lambda: NOW))
        self.assertTrue(client.get("/api/v1/stations?scope=live").json()["meta"]["demo"])
        self.assertEqual(client.get("/api/v1/demo").json()["phase"], 0)
        self.assertEqual(client.post("/api/v1/demo/advance").json()["phase"], 1)


class FixtureTests(unittest.TestCase):
    """Regenerate with ``python -m api.fixtures`` after a deliberate contract change."""

    @classmethod
    def setUpClass(cls):
        cls.current = fixtures.build()

    def saved(self, name):
        return json.loads((fixtures.DIRECTORY / name).read_text(encoding="utf-8"))

    def test_examples(self):
        self.assertEqual(self.current["examples.json"], self.saved("examples.json"))

    def test_openapi_contract(self):
        # Routes, parameters and response fields; wording varies by FastAPI version.
        def contract(document):
            routes = {
                path: {method: (sorted((p["name"], p["in"], p["required"]) for p in op.get("parameters", [])),
                                sorted(op["responses"]))
                       for method, op in methods.items()}
                for path, methods in document["paths"].items()}
            models = {name: sorted(model.get("properties", {}))
                      for name, model in document["components"]["schemas"].items()
                      if name not in ("HTTPValidationError", "ValidationError")}
            return json.loads(json.dumps([routes, models]))

        self.assertEqual(contract(self.current["openapi.json"]), contract(self.saved("openapi.json")))


if __name__ == "__main__":
    unittest.main()
