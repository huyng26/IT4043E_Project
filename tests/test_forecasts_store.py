"""Forecast storage (database/forecasts.py) and the API's Mongo reads, on the in-memory fake.

Pure Python plus pymongo's types; skipped without pymongo. SYNTHETIC fixtures.
"""

import unittest

from ml_support import prediction_row, sample_card

try:
    import pymongo  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest("pymongo is not installed") from error

from datetime import datetime, timezone

from fake_mongo import FakeDatabase

from api.errors import NotFound
from api.repository import NO_FORECAST, MongoRepository
from database import forecasts as store

ORIGIN = "2026-03-10T12:00:00+00:00"
WHEN = datetime(2026, 3, 10, 12, tzinfo=timezone.utc)


def live_db():
    database = FakeDatabase("urban_air_quality")
    store.initialize_forecasts(database, "live")
    return database


class StoreTests(unittest.TestCase):
    def test_scopes_do_not_mix(self):
        store.initialize_forecasts(FakeDatabase("urban_air_quality_quality"), "experiment")
        with self.assertRaises(ValueError):
            store.initialize_forecasts(FakeDatabase("urban_air_quality_quality"), "live")
        with self.assertRaises(ValueError):
            store.initialize_forecasts(FakeDatabase("urban_air_quality"), "experiment")
        database = live_db()
        with self.assertRaises(ValueError):
            store.initialize_forecasts(database, "experiment")  # recorded scope is live

    def test_validators_name_the_fields_the_documents_have(self):
        card = sample_card()
        document = store.model_document(card, scope="live", run_id="live")
        required = store.VALIDATORS[store.MODELS]["$jsonSchema"]["required"]
        self.assertFalse(set(required) - set(document))
        row = store.prediction_document(
            prediction_row("s1", ORIGIN, 3, card["model_id"]), scope="live", run_id="live")
        required = store.VALIDATORS[store.PREDICTIONS]["$jsonSchema"]["required"]
        self.assertFalse(set(required) - set(row))
        self.assertIsInstance(row["origin"], datetime)
        with self.assertRaises(ValueError):
            store.model_document(card, scope="live", run_id="r1")

    def test_models_are_immutable_and_one_is_served(self):
        database = live_db()
        first = store.model_document(sample_card("m1"), scope="live", run_id="live")
        store.register_model(database, first)
        store.register_model(database, first)  # same card again is fine
        changed = store.model_document({**sample_card("m1"), "feature_version": "other"},
                                       scope="live", run_id="live")
        with self.assertRaises(ValueError):
            store.register_model(database, changed)
        store.register_model(database, store.model_document(
            sample_card("m2", promoted=False, created="2026-03-11T00:00:00+00:00"),
            scope="live", run_id="live"))
        self.assertIsNone(store.served_model(database, "live", "live"))
        store.activate_model(database, "m1")
        store.activate_model(database, "m2")
        served = store.served_model(database, "live", "live")
        self.assertEqual(served["model_id"], "m2")
        self.assertEqual(served["serving_policy"], "persistence")
        self.assertFalse(database[store.MODELS].find_one({"model_id": "m1"})["serving"])
        with self.assertRaises(ValueError):
            store.activate_model(database, "nope")

    def test_predictions_are_keyed_and_rewritten_not_duplicated(self):
        database = live_db()
        rows = [prediction_row("s1", ORIGIN, h, "m1", value=float(h)) for h in range(1, 25)]
        self.assertEqual(store.write_predictions(database, rows, scope="live", run_id="live"), 24)
        rows[0] = {**rows[0], "prediction_ug_m3": 99.0}
        store.write_predictions(database, rows, scope="live", run_id="live")
        self.assertEqual(database[store.PREDICTIONS].count_documents({}), 24)
        read = store.read_predictions(database, "live", "live", "s1", "m1", WHEN)
        self.assertEqual([r["horizon_hours"] for r in read], list(range(1, 25)))
        self.assertEqual(read[0]["prediction_ug_m3"], 99.0)
        self.assertEqual(store.latest_origin(database, "live", "live", "s1", "m1"), WHEN)
        self.assertEqual(len(store.read_predictions(database, "live", "live", "s1", "m1", WHEN, 5)), 1)
        # another model, another station and another run are other keys
        other = [prediction_row("s2", ORIGIN, 1, "m1"), prediction_row("s1", ORIGIN, 1, "m2")]
        store.write_predictions(database, other, scope="live", run_id="live")
        store.write_predictions(database, other[:1], scope="experiment", run_id="r1")
        self.assertEqual(database[store.PREDICTIONS].count_documents({}), 27)

    def test_the_baseline_is_labeled_and_traceable(self):
        self.assertEqual(store.served_label("m1", "model"), "m1")
        self.assertEqual(store.served_label("m1", "persistence"), "persistence:m1")
        self.assertEqual(store.trained_id("persistence:m1"), "m1")


class RepositoryTests(unittest.TestCase):
    def setUp(self):
        self.database = live_db()
        self.repository = MongoRepository({"live": self.database})

    def ask(self, **extra):
        return self.repository.forecasts(
            scope="live", run_id=None, station_id="s1", origin=None, horizon=None, model=None,
            **extra)

    def serve(self, card, label, **rows):
        store.register_model(self.database, store.model_document(card, scope="live", run_id="live"))
        store.activate_model(self.database, card["model_id"])
        store.write_predictions(self.database, [
            prediction_row("s1", ORIGIN, h, label, **rows) for h in (1, 2, 3)],
            scope="live", run_id="live")

    def test_no_model_is_unavailable_with_a_reason(self):
        result = self.ask()
        self.assertEqual((result["status"], result["rows"], result["reason"]),
                         ("unavailable", [], NO_FORECAST))
        self.assertIsNone(self.repository.model_metrics(model_id="x", split="test")["data"])

    def test_a_model_without_predictions_for_the_station_says_so(self):
        self.serve(sample_card("m1"), "m1")
        self.database[store.PREDICTIONS].documents.clear()
        result = self.ask()
        self.assertEqual(result["status"], "unavailable")
        self.assertIn("No predictions", result["reason"])

    def test_served_predictions_are_the_newest_origin_of_the_served_model(self):
        self.serve(sample_card("m1"), "m1")
        store.write_predictions(self.database, [
            prediction_row("s1", "2026-03-10T11:00:00+00:00", 1, "m1", value=1.0)],
            scope="live", run_id="live")
        result = self.ask()
        self.assertEqual(result["status"], "ready")
        self.assertEqual([r["horizon_hours"] for r in result["rows"]], [1, 2, 3])
        self.assertEqual({r["model_id"] for r in result["rows"]}, {"m1"})
        self.assertEqual(result["rows"][0]["origin"], WHEN)
        self.assertIn("SYNTHETIC", result["reason"])
        one = self.repository.forecasts(scope="live", run_id=None, station_id="s1",
                                        origin=WHEN, horizon=2, model=None)
        self.assertEqual([r["horizon_hours"] for r in one["rows"]], [2])

    def test_forecast_stations_follow_the_served_label(self):
        listed = lambda: self.repository.forecast_stations(scope="live", run_id=None)  # noqa: E731
        self.assertEqual((listed()["status"], listed()["rows"]), ("unavailable", []))
        self.serve(sample_card("m1"), "m1")
        store.write_predictions(self.database, [
            prediction_row("openaq:1", ORIGIN, 1, "m1"),
            prediction_row("openaq:1", ORIGIN, 2, "m1"),
            prediction_row("openaq:2", ORIGIN, 1, "m1", value=None, status="unavailable"),
            prediction_row("openaq:3", ORIGIN, 1, "other")], scope="live", run_id="live")
        self.assertEqual((listed()["status"], listed()["rows"]), ("ready", ["openaq:1", "s1"]))

    def test_a_degraded_input_is_reported_as_stale_and_unavailable_has_no_value(self):
        card = sample_card("m1", promoted=False)
        store.register_model(self.database, store.model_document(card, scope="live", run_id="live"))
        store.activate_model(self.database, "m1")
        store.write_predictions(self.database, [
            prediction_row("s1", ORIGIN, 1, "persistence:m1", status="degraded", policy="persistence"),
            prediction_row("s1", ORIGIN, 2, "persistence:m1", value=None, status="unavailable",
                           policy="persistence")], scope="live", run_id="live")
        rows = self.ask()["rows"]
        self.assertEqual([(r["status"], r["prediction_ug_m3"]) for r in rows],
                         [("stale", 12.5), ("unavailable", None)])
        self.assertTrue(all(r["model_id"] == "persistence:m1" for r in rows))
        self.assertIn("persistence baseline", self.ask()["reason"])

    def test_metrics_by_model_id_or_baseline_label(self):
        self.serve(sample_card("m1"), "m1")
        for label in ("m1", "persistence:m1"):
            result = self.repository.model_metrics(model_id=label, split="test")
            self.assertEqual(result["status"], "ready")
            self.assertEqual(result["data"]["model_id"], "m1")
            self.assertEqual(len(result["data"]["horizons"]), 24)
        with self.assertRaises(NotFound):
            self.repository.model_metrics(model_id="unknown", split="test")
        self.assertEqual(self.repository.model_metrics(model_id="m1", split="train")["status"],
                         "unavailable")


if __name__ == "__main__":
    unittest.main()
