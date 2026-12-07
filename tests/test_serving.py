"""Resolver behavior, mapped to "Required corner cases" in docs/batch-serving.md."""

import json
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

from batch_support import catalog, hour

try:
    import pymongo  # noqa: F401
    from pymongo.errors import DuplicateKeyError, ServerSelectionTimeoutError
except ImportError as error:
    raise unittest.SkipTest("pymongo is not installed") from error

from fake_mongo import test_database
from test_generations import KEY, build, hour_row, manifest, publish

from database import products as store
from database import serving
from database.serving import ServingResolver, ServingUnavailable, UnknownRun
from streaming.batch_input import BatchContext
from streaming.products import order_text, weather_key

REAL_MONGO = bool(os.getenv("TEST_MONGO_URI"))
LIVE = {"scope": "live", "run_id": "live"}
PM_FIELDS = {"key", "station_id", "hour_start", "value_ug_m3", "usable", "status", "reason",
             "coverage", "coverage_reason", "observation_count", "warnings", "execution",
             "generation_id", "dependency_version", "rule_version"}
WX_FIELDS = {"key", "location_id", "model", "valid_time", "available_at", "variables", "status",
             "execution", "generation_id", "dependency_version", "rule_version"}


def weather_row(n=0, model="gfs", temperatures=((30, 1.0), (0, 2.0))):
    """``temperatures`` are ``(available minutes, value)``, newest first."""
    time = order_text(hour(n))
    return {
        "key": weather_key("grid:1", model, time), "location_id": "grid:1", "model": model,
        "valid_time": time, "vintages": [
            {"vintage_id": str(minutes), "vintage_order": "", "issue_time": None,
             "available_at": order_text(hour(0) + timedelta(minutes=minutes)),
             "collected_at": order_text(hour(0)),
             "variables": [{"name": "temperature_2m", "value": value, "unit": "°C",
                            "usable": value is not None,
                            "flags": [] if value is not None else ["missing_value"]}]}
            for minutes, value in temperatures]}


class ServingCase(unittest.TestCase):
    def setUp(self):
        self.db, cleanup = test_database()
        self.addCleanup(cleanup)
        store.initialize_products(self.db, "live")
        self.resolver = ServingResolver(self.db)

    def history(self, start=0, end=24, limit=100, **options):
        return self.resolver.history(scope="live", run_id=None, station_id="openaq:1",
                                     start=hour(start), end=hour(end), limit=limit, **options)

    def weather(self, **options):
        return self.resolver.weather(**{
            "scope": "live", "run_id": None, "location_id": "grid:1", "start": hour(0),
            "end": hour(24), "limit": 100, **options})

    def latest(self):
        return self.resolver.latest(scope="live", run_id=None, station_id="openaq:1")

    def register(self, n=0, offset=10, **options):
        return serving.register_change(self.db, **LIVE, ref=serving.pm25_ref("openaq:1", hour(n)),
                                       **{**KEY, "offset": offset, **options})

    def applied(self, change, n=0):
        serving.mark_applied(self.db, **LIVE, key=hour_row(n)["key"], change_id=change)

    def begin(self, n=0):
        return serving.begin_recompute(self.db, **LIVE, key=hour_row(n)["key"])

    def speed(self, version, row):
        return serving.publish_speed(self.db, **LIVE, rule_version="rules-v2",
                                     input_version=version, product=row)

    def frontier(self, end):
        serving.advance_frontier(self.db, **LIVE, offsets=[{**KEY, "end_offset": end}])


class BatchReadTests(ServingCase):
    def test_contract_shapes(self):
        publish(self.db, "g1", [hour_row()], weather=[weather_row()])
        result = self.history()
        self.assertEqual(set(result), {"status", "generation_id", "cutoff_id", "rows", "next_after"})
        self.assertEqual((result["status"], result["generation_id"], result["cutoff_id"]),
                         ("ready", "g1", "m9"))
        (row,) = result["rows"]
        self.assertEqual(set(row), PM_FIELDS)
        self.assertEqual((row["hour_start"], row["value_ug_m3"], row["execution"], row["status"]),
                         (hour(0), 40.0, "batch", "ready"))
        self.assertEqual(row["hour_start"].utcoffset(), timedelta(0))
        (wx,) = self.weather()["rows"]
        self.assertEqual(set(wx), WX_FIELDS)
        self.assertEqual(wx["variables"]["temperature_2m"],
                         {"value": 1.0, "unit": "°C", "usable": True, "flags": []})
        json.dumps([row, wx], default=str)

    def test_null_row_is_explicit(self):
        publish(self.db, "g1", [hour_row(value=None)])
        (row,) = self.history()["rows"]
        self.assertEqual((row["value_ug_m3"], row["usable"], row["status"], row["reason"]),
                         (None, False, "ready", "missing_value"))

    def test_absent_row_is_missing_never_an_older_generations_value(self):
        publish(self.db, "g1", [hour_row(0), hour_row(1)])
        publish(self.db, "g2", [hour_row(1)], end=10)
        self.assertEqual([r["hour_start"] for r in self.history()["rows"]], [hour(1)])
        self.applied(self.register(offset=10))  # even when the key is known to exist
        self.assertEqual([r["hour_start"] for r in self.history()["rows"]], [hour(1)])

    def test_statuses_without_rows(self):
        self.assertEqual(self.history()["status"], "unavailable")
        state = store.begin_generation(self.db, "g0", manifest())
        store.fail_generation(self.db, state, "boom")
        self.assertEqual(self.history()["status"], "failed")
        self.assertEqual(self.latest(), {"status": "failed", "latest_observation": None,
                                         "latest_usable": None})
        publish(self.db, "g1", [hour_row()])
        self.assertEqual(self.history(start=5)["status"], "empty")

    def test_end_is_exclusive(self):
        publish(self.db, "g1", [hour_row(n) for n in range(4)])
        self.assertEqual(len(self.history(1, 3)["rows"]), 2)

    def test_pages_are_complete_and_bound_to_a_generation(self):
        publish(self.db, "g1", [hour_row(n) for n in range(5)])
        seen, after = [], None
        while True:
            page = self.history(limit=2, after=after)
            seen += [r["hour_start"] for r in page["rows"]]
            after = page["next_after"]
            if after is None:
                break
            json.dumps(after)
            first = after
        self.assertEqual(seen, [hour(n) for n in range(5)])
        publish(self.db, "g2", [hour_row(n) for n in range(5)])
        page = self.history(limit=2, after=first)
        self.assertEqual((page["status"], page["rows"], page["next_after"]), ("stale", [], None))

    def test_weather_pages_include_every_model(self):
        publish(self.db, "g1", weather=[weather_row(n, m) for n in range(3) for m in ("a", "b~c")])
        seen, after = [], None
        while True:
            page = self.weather(limit=1, after=after)
            seen += [(r["valid_time"], r["model"]) for r in page["rows"]]
            after = page["next_after"]
            if after is None:
                break
        self.assertEqual(seen, [(hour(n), m) for n in range(3) for m in ("a", "b~c")])
        self.assertEqual(len(self.weather(model="a")["rows"]), 3)

    def test_weather_vintage_after_the_origin_is_excluded(self):
        publish(self.db, "g1", weather=[weather_row()])
        before = lambda minutes: [  # noqa: E731
            r["variables"]["temperature_2m"]["value"]
            for r in self.weather(available_before=hour(0) + timedelta(minutes=minutes))["rows"]]
        self.assertEqual(before(31), [1.0])
        self.assertEqual(before(30), [2.0])  # strictly before
        self.assertEqual(before(0), [])

    def test_newest_vintage_wins_even_when_unusable(self):
        publish(self.db, "g1", weather=[weather_row(temperatures=((30, None), (0, 2.0)))])
        (row,) = self.weather()["rows"]
        self.assertIsNone(row["variables"]["temperature_2m"]["value"])

    def test_latest_separates_observation_from_usable(self):
        publish(self.db, "g1", [hour_row(n, None if n > 250 else 5.0) for n in range(600)])
        result = self.latest()
        self.assertEqual(result["latest_observation"]["hour_start"], hour(599))
        self.assertEqual(result["latest_usable"]["hour_start"], hour(250))
        self.assertEqual(result["status"], "ready")

    def test_arguments_are_checked(self):
        for options in ({"limit": 0}, {"limit": 1001}, {"start": 5, "end": 5}, {"after": "junk"}):
            with self.subTest(options), self.assertRaises(ValueError):
                self.history(**options)
        with self.assertRaises(ValueError):
            self.resolver.history(scope="live", run_id=None, station_id="x", limit=1,
                                  start=datetime(2026, 1, 1), end=hour(1))
        with self.assertRaises(ValueError):
            self.resolver.latest(scope="live", run_id="r", station_id="x")
        with self.assertRaises(ValueError):
            self.resolver.latest(scope="experiment", run_id=None, station_id="x")

    def test_unknown_run_and_unavailable_store(self):
        with self.assertRaises(UnknownRun):
            self.resolver.quality_summary(scope="experiment", run_id="nope")

        class Broken:
            def __getattr__(self, name):
                raise ServerSelectionTimeoutError("down")

        with self.assertRaises(ServingUnavailable):
            ServingResolver(Broken()).latest(scope="live", run_id=None, station_id="x")


class ReadOnlyTests(ServingCase):
    def test_reads_need_no_write_permission(self):
        """The API's MongoDB user is read-only: only find/find_one may be called."""
        publish(self.db, "g1", [hour_row(0), hour_row(1)], weather=[weather_row()])
        real = self.db

        class Collection:
            def __init__(self, name):
                self.find, self.find_one = real[name].find, real[name].find_one

        class Database:
            def __getitem__(self, name):
                return Collection(name)

            __getattr__ = __getitem__

        before = sorted(real.list_collection_names())
        self.resolver = ServingResolver(Database())
        self.register(n=1)
        self.assertEqual(self.history()["status"], "recomputing")
        self.assertEqual(self.weather()["status"], "ready")
        self.assertIsNotNone(self.latest()["latest_usable"])
        self.resolver.quality_summary(scope="live", run_id=None)
        with self.assertRaises(UnknownRun):
            self.resolver.latest(scope="experiment", run_id="nope", station_id="x")
        self.assertEqual(set(real.list_collection_names()) - set(before) - {"key_dependencies"}, set())


class EpochTests(ServingCase):
    def test_each_epoch_of_a_partition_is_covered_by_its_own_range(self):
        ranges = [{**KEY, "topic_epoch": e, "start_offset": 0, "end_offset": n}
                  for e, n in (("epoch-1", 50), ("epoch-2", 5))]
        publish(self.db, "g1", [hour_row()], cutoff=ranges)
        self.applied(self.register(offset=50))
        self.applied(self.register(offset=5, topic_epoch="epoch-2"))
        self.assertEqual(self.history()["status"], "ready")
        self.applied(self.register(offset=6, topic_epoch="epoch-2"))  # below epoch-1's end
        self.assertEqual(self.history()["status"], "recomputing")
        # A generation that forgot the old epoch may not replace this one.
        with self.assertRaises(store.GenerationError):
            publish(self.db, "g2", [hour_row()], cutoff=ranges[1:])


class ReconciliationTests(ServingCase):
    def setUp(self):
        super().setUp()
        publish(self.db, "g1", [hour_row(0, 40.0), hour_row(1, 7.0)])  # cutoff: offset 9

    def first(self):
        result = self.history()
        row = result["rows"][0]
        return result["status"], row["status"], row["value_ug_m3"], row["execution"]

    RECOMPUTING = ("recomputing", "recomputing", None, None)
    BATCH = ("ready", "ready", 40.0, "batch")

    def test_post_cutoff_correction_40_to_null(self):
        change = self.register(offset=10)
        self.assertEqual(self.first(), self.RECOMPUTING)          # registered, fact not written
        self.assertIsNone(self.begin())
        self.applied(change)
        self.assertEqual(self.first(), self.RECOMPUTING)          # fact written, not recomputed
        self.assertEqual(self.history()["rows"][1]["value_ug_m3"], 7.0)  # other keys unaffected
        self.assertTrue(self.speed(self.begin()["input_version"], hour_row(0, None)))
        self.assertEqual(self.first(), self.RECOMPUTING)          # speed has not caught up yet
        self.frontier(10)
        self.assertEqual(self.first(), ("ready", "ready", None, "speed"))
        publish(self.db, "g2", [hour_row(0, None), hour_row(1, 7.0)], end=10)
        self.assertEqual(self.first(), ("ready", "ready", None, "batch"))

    def test_a_value_is_never_40_at_any_step_after_registration(self):
        change = self.register(offset=10)
        self.frontier(9)
        for step in (
            lambda: self.register(offset=10),                       # retried registration
            lambda: self.applied(change),
            lambda: self.speed(self.begin()["input_version"], hour_row(0, None)),
            lambda: self.frontier(10),
            lambda: self.applied(self.register(offset=10)),         # whole batch retried
            lambda: self.speed(self.begin()["input_version"], hour_row(0, None)),
            lambda: publish(self.db, "g2", [hour_row(1, 7.0)], end=10),
        ):
            step()
            self.assertNotIn(40.0, [r["value_ug_m3"] for r in self.history()["rows"]])
            latest = self.latest()["latest_usable"]
            self.assertTrue(latest is None or latest["value_ug_m3"] == 7.0)

    def test_batch_with_the_correction_keeps_it_after_guarded_rollback(self):
        self.applied(self.register(offset=10))
        self.frontier(10)
        publish(self.db, "g2", [hour_row(0, None), hour_row(1, 7.0)], end=10)
        store.rollback_generation(self.db, "g1", expected="g2")
        self.assertEqual(self.first(), self.RECOMPUTING)

    def test_old_recompute_cannot_publish(self):
        self.applied(self.register(offset=10))
        old = self.begin()["input_version"]
        change = self.register(offset=11)                # arrives during the recompute
        self.assertFalse(self.speed(old, hour_row(0, 41.0)))
        self.applied(change)
        self.assertFalse(self.speed(old, hour_row(0, 41.0)))
        self.assertTrue(self.speed(self.begin()["input_version"], hour_row(0, None)))
        self.frontier(11)
        self.assertEqual(self.first(), ("ready", "ready", None, "speed"))

    def test_failed_product_write_leaves_the_key_dirty(self):
        self.applied(self.register(offset=10))  # crash before publish_speed
        self.assertEqual(list(serving.dirty_keys(self.db, **LIVE)), [hour_row(0)["key"]])
        self.speed(self.begin()["input_version"], hour_row(0, None))
        self.assertEqual(list(serving.dirty_keys(self.db, **LIVE)), [])

    def test_archive_behind_speed(self):
        self.applied(self.register(offset=10))
        self.speed(self.begin()["input_version"], hour_row(0, 55.0))
        self.frontier(20)
        publish(self.db, "g2", [hour_row(0, 40.0), hour_row(1, 7.0)], end=9)  # same old cutoff
        self.assertEqual(self.first(), ("ready", "ready", 55.0, "speed"))

    def test_batch_ahead_of_speed(self):
        # Speed holds a product at a current version, but has not applied everything
        # the batch saw, so its row may miss input: it must not be served.
        self.applied(self.register(offset=30, partition=1))
        self.speed(self.begin()["input_version"], hour_row(0, 55.0))
        self.frontier(5)
        self.assertEqual(self.first(), self.RECOMPUTING)
        self.frontier(9)
        self.assertEqual(self.first(), ("ready", "ready", 55.0, "speed"))

    def test_batch_covering_a_pending_change_waits_for_it(self):
        change = self.register(offset=5)
        self.assertEqual(self.first(), self.RECOMPUTING)
        self.applied(change)
        self.assertEqual(self.first(), self.BATCH)

    def test_other_topic_epoch_is_not_covered(self):
        self.applied(self.register(offset=0, topic_epoch="epoch-2"))
        self.assertEqual(self.first(), self.RECOMPUTING)

    def test_new_key_without_any_batch_row(self):
        self.applied(self.register(n=3, offset=10), n=3)
        self.speed(self.begin(3)["input_version"], hour_row(3, 3.0))
        self.frontier(10)
        row = self.history()["rows"][2]
        self.assertEqual((row["hour_start"], row["value_ug_m3"], row["generation_id"]),
                         (hour(3), 3.0, None))

    def test_catalog_change_recomputes_affected_keys(self):
        ref = serving.pm25_ref("openaq:1", hour(0))
        context = BatchContext(catalog=catalog())
        change = serving.register_context_change(
            self.db, **LIVE, ref=ref, catalog_version=context.catalog_version)
        self.applied(change)
        self.assertEqual(self.first(), self.RECOMPUTING)
        publish(self.db, "g2", [hour_row(0, 40.0)], context=context)
        self.assertEqual(self.first(), self.BATCH)
        with self.assertRaises(ValueError):
            serving.register_context_change(self.db, **LIVE, ref=ref)

    def test_weather_mapping_change_recomputes(self):
        publish(self.db, "g2", weather=[weather_row(model="gfs")])
        ref = serving.weather_ref("grid:1", "gfs", hour(0))
        serving.register_context_change(self.db, **LIVE, ref=ref, mapping_version="new")
        result = self.weather()
        self.assertEqual((result["status"], result["rows"][0]["variables"]), ("recomputing", {}))

    def test_weather_speed_product(self):
        publish(self.db, "g2", weather=[weather_row(model="gfs")])
        row = weather_row(temperatures=((60, 9.0), (30, 1.0), (0, 2.0)))
        change = serving.register_change(
            self.db, **LIVE, ref=serving.weather_ref("grid:1", "gfs", hour(0)), **KEY, offset=10)
        serving.mark_applied(self.db, **LIVE, key=row["key"], change_id=change)
        version = serving.begin_recompute(self.db, **LIVE, key=row["key"])["input_version"]
        self.speed(version, row)
        self.frontier(10)
        (read,) = self.weather()["rows"]
        self.assertEqual((read["variables"]["temperature_2m"]["value"], read["execution"]),
                         (9.0, "speed"))

    def test_rule_promotion_does_not_hide_a_pending_change(self):
        self.register(offset=10)
        publish(self.db, "old-rules", [hour_row(0, 40.0)], rule="rules-v1")
        store.promote_rule(self.db, "live", "live", "rules-v1", expected="rules-v2")
        self.assertEqual(self.first(), self.RECOMPUTING)

    def test_speed_product_of_another_rule_is_not_served(self):
        self.applied(self.register(offset=10))
        self.speed(self.begin()["input_version"], hour_row(0, 55.0))
        self.frontier(10)
        publish(self.db, "old-rules", [hour_row(0, 40.0)], rule="rules-v1")
        store.promote_rule(self.db, "live", "live", "rules-v1", expected="rules-v2")
        self.assertEqual(self.first(), self.RECOMPUTING)

    def test_latest_reports_a_newer_recomputing_key(self):
        publish(self.db, "g2", [hour_row(0, 40.0), hour_row(1, 7.0), hour_row(2, None)])
        self.register(n=1, offset=10)
        result = self.latest()
        self.assertEqual((result["status"], result["latest_usable"]["hour_start"]),
                         ("recomputing", hour(0)))

    def test_outdated_speed_product_is_not_served(self):
        self.applied(self.register(offset=10))
        self.speed(self.begin()["input_version"], hour_row(0, 55.0))
        self.applied(self.register(offset=11))  # applied, but not recomputed yet
        self.frontier(11)
        self.assertEqual(self.first(), self.RECOMPUTING)

    def test_update_racing_a_read_is_not_served_as_current(self):
        case = self

        class Racing(ServingResolver):
            def _candidates(self, *args):
                found = super()._candidates(*args)
                self.races += 1
                if self.races <= self.limit:
                    # Between reading the dependency and returning; covered by the
                    # batch afterwards, so only the re-read can notice it.
                    case.applied(case.register(offset=5))
                return found

        for limit, expected in ((1, self.BATCH), (99, self.RECOMPUTING)):
            self.resolver = Racing(self.db)
            self.resolver.races, self.resolver.limit = 0, limit
            self.assertEqual(self.first(), expected)
            self.assertEqual(self.resolver.races, limit + 1 if limit == 1 else serving.READ_ATTEMPTS)

    @unittest.skipIf(REAL_MONGO, "simulated with the fake; see the threaded test")
    def test_registration_survives_a_concurrent_first_insert(self):
        collection = self.db.key_dependencies
        original = collection.update_one

        def raced(query, update, upsert=False):
            collection.update_one = original
            original({"_id": query["_id"]}, {**update, "$addToSet": {"pending": "other"}}, upsert=True)
            raise DuplicateKeyError("another writer inserted the key first")

        collection.update_one = raced
        change = self.register(offset=10)
        self.assertEqual(set(collection.find_one({})["pending"]), {"other", change})

    @unittest.skipUnless(REAL_MONGO, "needs TEST_MONGO_URI")
    def test_concurrent_writers_on_a_real_server(self):
        with ThreadPoolExecutor(16) as pool:
            changes = set(pool.map(lambda n: self.register(offset=n), [10 + n % 32 for n in range(64)]))
        (key,) = self.db.key_dependencies.find({})
        self.assertEqual((set(key["pending"]), key["input_version"]), (changes, 32))
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(self.applied, changes))
            won = list(pool.map(lambda v: self.speed(32, hour_row(0, float(v))), range(8)))
        self.assertTrue(all(won))
        names = [f"c{n}" for n in range(8)]
        for name in names:
            build(self.db, name)

        def activate(name):
            try:
                store.activate_generation(self.db, name, expected="g1")
                return name
            except store.PublicationLost:
                return None

        with ThreadPoolExecutor(8) as pool:
            (winner,) = [n for n in pool.map(activate, names) if n]
        self.assertEqual(self.history()["generation_id"], winner)

    def test_topic_names_with_dots(self):
        self.applied(self.register(offset=1, topic="a.b$c"))
        self.frontier(9)
        self.assertEqual(self.first(), self.RECOMPUTING)


class SummaryTests(ServingCase):
    def rows(self):
        bucket = {"deliveries": 3, "accepted": 2, "quarantined": 1, "usable": 1,
                  "expected_sensor_hours": 2, "usable_expected_sensor_hours": 1,
                  "counts": [{"kind": "flag", "name": "missing_value", "count": 1},
                             {"kind": "quarantine", "name": "invalid_json", "count": 1},
                             {"kind": "repair", "name": "numeric_string_parsed", "count": 2}]}
        return [{"domain": d, "hour": h, **bucket} for d in ("pm25", "weather")
                for h in (order_text(hour(0)), order_text(hour(1)), None)]

    def summary(self, **options):
        return self.resolver.quality_summary(scope="live", run_id=None, **options)

    def test_totals_window_and_domain(self):
        context = BatchContext(catalog=catalog(), window_start=hour(0), window_end=hour(2))
        publish(self.db, "g1", summaries=self.rows(), context=context)
        result = self.summary()
        self.assertEqual((result["status"], result["rule_version"], set(result["domains"])),
                         ("ready", "rules-v2", {"pm25", "weather"}))
        self.assertEqual(result["domains"]["pm25"], {
            "deliveries": 9, "accepted": 6, "quarantined": 3, "usable": 3,
            "repairs": {"numeric_string_parsed": 6}, "flags": {"missing_value": 3},
            "quarantine_reasons": {"invalid_json": 3}, "coverage": 0.5, "coverage_reason": None})
        self.assertEqual(result["domains"]["weather"]["coverage_reason"], "no_expected_cadence")
        one = self.summary(start=hour(1), end=hour(2), domain="pm25")["domains"]
        self.assertEqual((list(one), one["pm25"]["deliveries"]), (["pm25"], 3))
        wide = self.summary(start=hour(-1), end=hour(2))["domains"]["pm25"]
        self.assertEqual((wide["coverage"], wide["coverage_reason"]),
                         (None, "outside_generation_window"))

    def test_statuses_and_unknown_coverage(self):
        self.assertEqual(self.summary(), {"status": "unavailable", "generation_id": None,
                                          "rule_version": "rules-v2", "domains": {}})
        publish(self.db, "g1", summaries=self.rows())
        self.assertEqual(self.summary()["domains"]["pm25"]["coverage_reason"], "catalog_not_provided")
        self.assertEqual(self.summary(start=hour(9))["status"], "empty")
        self.frontier(9)
        self.assertEqual(self.summary()["status"], "ready")
        self.frontier(10)
        self.assertEqual(self.summary()["status"], "stale")


class ExperimentTests(unittest.TestCase):
    def test_runs_are_separate(self):
        db, cleanup = test_database()
        self.addCleanup(cleanup)
        store.initialize_products(db, "experiment")
        for run, value in (("normal", 1.0), ("noisy", 2.0)):
            frozen = {**manifest(), "scope": "experiment", "run_id": run}
            state = store.begin_generation(db, f"g-{run}", frozen)
            store.write_rows(db, store.HOURLY, f"g-{run}", [hour_row(0, value)])
            store.validate_generation(
                db, state, {store.HOURLY: 1, store.WEATHER: 0, store.SUMMARIES: 0})
            store.activate_generation(db, f"g-{run}", expected=None)
        resolver = ServingResolver(db)
        for run, value in (("normal", 1.0), ("noisy", 2.0)):
            result = resolver.latest(scope="experiment", run_id=run, station_id="openaq:1")
            self.assertEqual(result["latest_usable"]["value_ug_m3"], value)
        self.assertEqual(
            resolver.latest(scope="live", run_id=None, station_id="openaq:1")["status"],
            "unavailable")


if __name__ == "__main__":
    unittest.main()
