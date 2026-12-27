"""P7 forecast routes through the HTTP app, over the in-memory repository (SYNTHETIC rows)."""

import logging
import unittest
import warnings
from datetime import datetime

from ml_support import prediction_row, sample_card

try:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        from fastapi.testclient import TestClient

    from api import fixtures
    from api.demo import DemoRepository, MemoryRepository, live_scope
    from api.main import create_app
except (ImportError, RuntimeError) as error:
    raise unittest.SkipTest("the api extra and httpx are not installed") from error

NOW = fixtures.NOW
ORIGIN = "2026-03-01T12:00:00+00:00"


def stored(row):
    return {**row, **{f: datetime.fromisoformat(row[f])
                      for f in ("origin", "valid_time", "input_cutoff", "produced_at")}}


def model_doc(card):
    return {"model_id": card["model_id"], "serving": True, "synthetic": card["synthetic"],
            "serving_policy": card["promotion"]["serving_policy"], "metrics": card["api_metrics"]}


class ForecastRouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.template = DemoRepository(NOW)

    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.repository = MemoryRepository(self.template.scopes)
        self.live = live_scope(NOW, 0)
        self.repository.scopes[None] = self.live
        self.client = TestClient(create_app(self.repository, self.template.reports,
                                            clock=lambda: NOW, environ={}),
                                 raise_server_exceptions=False)

    def get(self, url, status=200, **params):
        response = self.client.get(url, params={"scope": "live", **params})
        self.assertEqual(response.status_code, status, response.text)
        return response.json()

    def publish(self, card, label, **rows):
        self.live.models[card["model_id"]] = model_doc(card)
        self.live.predictions += [stored(prediction_row("demo:1", ORIGIN, h, label, **rows))
                                  for h in range(1, 25)]

    def test_demo_data_still_has_no_model(self):
        body = self.get("/api/v1/forecasts", station_id="demo:1")
        self.assertEqual((body["meta"]["status"], body["data"]), ("unavailable", []))
        self.assertIn("P7", body["meta"]["reason"])

    def test_the_served_model_forecast_is_returned_in_the_response_schema(self):
        self.publish(sample_card("m1"), "m1")
        body = self.get("/api/v1/forecasts", station_id="demo:1")
        self.assertEqual(body["meta"]["status"], "ready")
        self.assertEqual([r["horizon_hours"] for r in body["data"]], list(range(1, 25)))
        first = body["data"][0]
        self.assertEqual(first["model_id"], "m1")
        self.assertEqual(first["status"], "ready")
        self.assertEqual(first["origin"], "2026-03-01T12:00:00Z")
        self.assertEqual(first["valid_time"], "2026-03-01T13:00:00Z")
        self.assertEqual(first["input_cutoff"], "2026-03-01T12:00:00Z")
        self.assertIn("SYNTHETIC", body["meta"]["reason"])  # never shown as a result
        self.assertEqual(len(self.get("/api/v1/forecasts", station_id="demo:1", horizon=5)["data"]), 1)
        self.assertEqual(self.get("/api/v1/forecasts", station_id="demo:1",
                                  origin="2026-03-01T12:00:00Z")["meta"]["status"], "ready")
        self.assertEqual(self.get("/api/v1/forecasts", station_id="demo:1",
                                  origin="2026-03-01T11:00:00Z")["meta"]["status"], "unavailable")

    def test_forecast_stations_lists_only_places_with_numbers(self):
        self.assertEqual(self.get("/api/v1/forecasts/stations")["data"], [])
        self.publish(sample_card("m1"), "m1")
        self.live.predictions.append(stored(prediction_row(
            "demo:2", ORIGIN, 1, "m1", value=None, status="unavailable")))
        self.live.predictions.append(stored(prediction_row("demo:3", ORIGIN, 1, "old-model")))
        body = self.get("/api/v1/forecasts/stations")
        self.assertEqual((body["meta"]["status"], body["data"]), ("ready", ["demo:1"]))

    def test_a_baseline_forecast_is_labeled(self):
        self.publish(sample_card("m1", promoted=False), "persistence:m1", policy="persistence")
        body = self.get("/api/v1/forecasts", station_id="demo:1")
        self.assertEqual({r["model_id"] for r in body["data"]}, {"persistence:m1"})
        self.assertIn("persistence baseline", body["meta"]["reason"])

    def test_unavailable_prediction_has_no_number(self):
        self.publish(sample_card("m1"), "m1", value=None, status="unavailable")
        row = self.get("/api/v1/forecasts", station_id="demo:1", horizon=1)["data"][0]
        self.assertEqual((row["status"], row["prediction_ug_m3"]), ("unavailable", None))

    def test_model_metrics(self):
        self.publish(sample_card("m1"), "m1")
        body = self.get("/api/v1/models/m1/metrics")
        self.assertEqual(body["data"]["model_id"], "m1")
        self.assertEqual(body["data"]["split"], "test")
        self.assertEqual(len(body["data"]["horizons"]), 24)
        self.assertEqual(self.get("/api/v1/models/persistence:m1/metrics")["data"]["model_id"], "m1")
        error = self.get("/api/v1/models/other/metrics", 404)
        self.assertEqual(error["error"]["code"], "unknown_model")

    def test_an_experiment_run_never_reads_live_predictions(self):
        self.publish(sample_card("m1"), "m1")
        run = next(k for k in self.repository.scopes if k)
        body = self.client.get("/api/v1/forecasts", params={
            "scope": "experiment", "run_id": run, "station_id": next(iter(
                s["station_id"] for s in self.repository.scopes[run].stations))}).json()
        self.assertEqual((body["meta"]["status"], body["data"]), ("unavailable", []))


if __name__ == "__main__":
    unittest.main()
