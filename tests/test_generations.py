"""Generation lifecycle: immutability, fencing, compare-and-swap, rollback, isolation."""

import unittest

from batch_support import catalog, cutoff_document, live, mappings

try:
    import pymongo  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest("pymongo is not installed") from error

from fake_mongo import test_database

from database import products as store
from database.serving import advance_frontier
from streaming.batch_input import BatchContext, input_manifest

KEY = {"topic": "air_quality_raw", "topic_epoch": "epoch-1", "partition": 0}


def manifest(end=9, *, rule="rules-v2", context=None, **changes):
    document = cutoff_document(live([b"{}"]), [
        {"path": "raw/live/live/air_quality_raw/a.parquet", "sha256": "0" * 64,
         "record_count": 1, "topic": "air_quality_raw"}], manifest_id=f"m{end}")
    document["cutoff"] = [{**KEY, "start_offset": 0, "end_offset": end}]
    return input_manifest({**document, **changes}, context or BatchContext(), rule_version=rule)


def hour_row(n=0, value=40.0):
    from batch_support import hour

    from streaming.products import order_text, pm25_key

    time = order_text(hour(n))
    return {"key": pm25_key("openaq:1", time), "station_id": "openaq:1", "hour_start": time,
            "value_ug_m3": value, "usable": value is not None,
            "reason": None if value is not None else "missing_value", "coverage": None,
            "coverage_reason": "catalog_not_provided", "observation_count": 1, "usable_count": 1,
            "quality_flags": [], "warnings": []}


def build(db, name, rows=(), *, weather=(), summaries=(), **options):
    """Run a whole build without Spark; stop before activation."""
    state = store.begin_generation(db, name, manifest(**options))
    counts = {}
    for collection, items in ((store.HOURLY, rows), (store.WEATHER, weather),
                              (store.SUMMARIES, summaries)):
        stats = store.write_rows(db, collection, name, items)
        assert not stats["conflicts"]
        counts[collection] = stats["rows"]
    store.validate_generation(db, state, counts)
    return state


def publish(db, name, rows=(), **options):
    state = build(db, name, rows, **options)
    store.activate_generation(db, name, expected=state["expected_previous"])


class GenerationTests(unittest.TestCase):
    def setUp(self):
        self.db, cleanup = test_database()
        self.addCleanup(cleanup)
        store.initialize_products(self.db, "live")

    def active(self, rule="rules-v2"):
        pointer = store.active_pointer(self.db, "live", "live", rule)
        return pointer and pointer["generation_id"]

    def status(self, name):
        return self.db.batch_generations.find_one({"_id": name})["status"]

    def test_publish_and_replace(self):
        publish(self.db, "g1", [hour_row()])
        self.assertEqual(self.active(), "g1")
        publish(self.db, "g2", [hour_row()], end=10)
        self.assertEqual(self.active(), "g2")
        self.assertEqual(self.db[store.HOURLY].count_documents({"generation_id": "g1"}), 1)

    def test_initialization_is_repeatable(self):
        store.initialize_products(self.db, "live")

    def test_interrupted_build_keeps_the_previous_generation(self):
        publish(self.db, "g1", [hour_row()])
        state = store.begin_generation(self.db, "g2", manifest(10))
        store.write_rows(self.db, store.HOURLY, "g2", [hour_row(0)])
        for change in (lambda: None, lambda: store.fail_generation(self.db, state, "boom")):
            change()
            with self.assertRaises(store.GenerationError):
                store.activate_generation(self.db, "g2", expected="g1")
            self.assertEqual(self.active(), "g1")
        # Retry completes the same generation; the rows already there are reused.
        publish(self.db, "g2", [hour_row(0), hour_row(1)], end=10)
        self.assertEqual(self.active(), "g2")
        self.assertEqual(self.db[store.HOURLY].count_documents({"generation_id": "g2"}), 2)
        self.assertEqual(self.db.batch_generations.find_one({"_id": "g2"})["attempts"], 2)

    def test_crash_after_validation_or_after_the_swap_is_retryable(self):
        build(self.db, "g1", [hour_row()])
        for _ in range(2):  # the second round finds the pointer already swapped
            state = store.begin_generation(self.db, "g1", manifest())
            self.assertEqual(state["status"], "validated")
            store.activate_generation(self.db, "g1", expected=state["expected_previous"])
        self.assertEqual(self.active(), "g1")

    def test_missing_rows_fail_validation(self):
        state = store.begin_generation(self.db, "g1", manifest())
        counts = dict.fromkeys(store.GENERATION_ROWS, 0)
        with self.assertRaises(store.GenerationError):
            store.validate_generation(self.db, state, {**counts, store.HOURLY: 1})
        self.assertEqual(self.status("g1"), "building")

    def test_rows_are_never_overwritten(self):
        build(self.db, "g1", [hour_row(value=40.0)])
        stats = store.write_rows(self.db, store.HOURLY, "g1", [hour_row(value=1.0)])
        self.assertEqual(stats["conflicts"], 1)
        self.assertEqual(self.db[store.HOURLY].find_one({})["value_ug_m3"], 40.0)

    def test_a_taken_over_attempt_is_fenced_out(self):
        slow = store.begin_generation(self.db, "g1", manifest())
        store.begin_generation(self.db, "g1", manifest())
        counts = dict.fromkeys(store.GENERATION_ROWS, 0)
        with self.assertRaises(store.GenerationError):
            store.validate_generation(self.db, slow, counts)
        store.fail_generation(self.db, slow, "late failure of the old attempt")
        self.assertEqual(self.status("g1"), "building")

    def test_a_name_cannot_be_reused_for_other_input(self):
        build(self.db, "g1")
        with self.assertRaises(store.GenerationError):
            store.begin_generation(self.db, "g1", manifest(99))

    def test_concurrent_generations_have_one_winner(self):
        publish(self.db, "g0")
        one, two = build(self.db, "g1", end=10), build(self.db, "g2", end=11)
        store.activate_generation(self.db, "g2", expected=two["expected_previous"])
        with self.assertRaises(store.PublicationLost):
            store.activate_generation(self.db, "g1", expected=one["expected_previous"])
        # Re-evaluating does not help either: g1 saw less input than the winner.
        with self.assertRaises(store.GenerationError):
            store.activate_generation(self.db, "g1", expected="g2")
        self.assertEqual(self.active(), "g2")
        # A loser with more input may win once it names the new active generation.
        build(self.db, "g3", end=12)
        store.activate_generation(self.db, "g3", expected="g2")
        self.assertEqual(self.active(), "g3")

    def test_first_publication_race(self):
        generation = {**build(self.db, "g1"), "_id": "g1"}
        build(self.db, "g2")
        store.activate_generation(self.db, "g2", expected=None)
        with self.assertRaises(store.PublicationLost):
            store._swap(self.db, generation, None)  # both saw no pointer
        self.assertEqual(self.active(), "g2")

    def test_swap_detects_a_b_a(self):
        publish(self.db, "a")
        seen = store.active_pointer(self.db, "live", "live", "rules-v2")
        publish(self.db, "b")
        store.rollback_generation(self.db, "a", expected="b")
        with self.assertRaises(store.PublicationLost):
            store._swap(self.db, {**build(self.db, "c"), "_id": "c"}, seen)
        self.assertEqual(self.active(), "a")

    def test_rollback_is_guarded(self):
        publish(self.db, "old", [hour_row(value=40.0)], end=9)
        publish(self.db, "new", [hour_row(value=None)], end=10)
        build_only = store.begin_generation(self.db, "half", manifest(10))
        self.assertEqual(build_only["status"], "building")
        for target in ("old", "half", "absent"):  # would revive 40, not validated, unknown
            with self.assertRaises(store.GenerationError):
                store.rollback_generation(self.db, target, expected="new")
        self.assertEqual(self.active(), "new")
        # Once speed applied everything the active generation saw, the resolver itself
        # keeps the retracted 40 hidden (see test_serving), so rollback is safe.
        advance_frontier(self.db, scope="live", run_id="live",
                         offsets=[{**KEY, "end_offset": 10}])
        with self.assertRaises(store.PublicationLost):
            store.rollback_generation(self.db, "old", expected="old-guess")
        store.rollback_generation(self.db, "old", expected="new")
        self.assertEqual(self.active(), "old")

    def test_rollback_to_equal_input_needs_no_speed(self):
        publish(self.db, "a")
        publish(self.db, "b")
        store.rollback_generation(self.db, "a", expected="b")
        self.assertEqual(self.active(), "a")

    def test_new_rule_version_is_separate_until_promoted(self):
        publish(self.db, "one", rule="rules-v1", end=9)
        publish(self.db, "two", rule="rules-v2", end=8)
        self.assertEqual((self.active("rules-v1"), self.active("rules-v2")), ("one", "two"))
        self.assertEqual(store.promoted_rule(self.db, "live", "live"), "rules-v1")
        with self.assertRaises(store.GenerationError):  # rules-v2 saw less input
            store.promote_rule(self.db, "live", "live", "rules-v2", expected="rules-v1")
        publish(self.db, "three", rule="rules-v2", end=9)
        with self.assertRaises(store.PublicationLost):
            store.promote_rule(self.db, "live", "live", "rules-v2", expected="rules-v2")
        store.promote_rule(self.db, "live", "live", "rules-v2", expected="rules-v1")
        self.assertEqual(store.promoted_rule(self.db, "live", "live"), "rules-v2")

    def test_context_is_part_of_the_generation_input(self):
        build(self.db, "g1")
        with self.assertRaises(store.GenerationError):
            store.begin_generation(self.db, "g1", manifest(context=BatchContext(
                catalog=catalog(), mappings=mappings())))


class IsolationTests(unittest.TestCase):
    def test_names(self):
        for name in ("urban_air_quality", "urban_air_quality_collector"):
            with self.assertRaises(ValueError):
                store.check_product_database(name, "experiment", {})
        for name in ("urban_air_quality_quality", "urban_air_quality_collector", "lab", ""):
            with self.assertRaises(ValueError):
                store.check_product_database(name, "live", {"QUALITY_MONGO_DATABASE": "lab"})
        store.check_product_database("urban_air_quality", "live", {})
        store.check_product_database("urban_air_quality_quality", "experiment", {})

    def test_databases_of_the_other_scope_are_refused(self):
        for scope, marker in (("live", "quality_decisions"), ("experiment", "measurements")):
            db, cleanup = test_database()
            self.addCleanup(cleanup)
            db[marker].insert_one({"_id": "x"})
            with self.assertRaises(ValueError):
                store.initialize_products(db, scope)
        db, cleanup = test_database()
        self.addCleanup(cleanup)
        store.initialize_products(db, "live")
        with self.assertRaises(ValueError):
            store.initialize_products(db, "experiment")


if __name__ == "__main__":
    unittest.main()
