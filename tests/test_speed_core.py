"""Speed engine semantics without Spark: parity with the batch reference, order and
duplicate invariance, corrections, the publish guard and recovery after partial writes.

The Spark job runs these same functions on partitions (tests/test_speed_spark.py).
"""

import json
import random
import unittest
from datetime import timedelta
from unittest import mock

from batch_support import hour, live, pm25, rich_live, weather, wrapped
from speed_support import (
    CLOCK, RULE, assert_close, experiment_config, factory, live_config, reference, source,
    speed_products,
)

from streaming.quality.contracts_v2 import EXPERIMENT_TOPICS, check_experiment_topics
from streaming.speed_core import log_line, run_batch

try:
    import pymongo  # noqa: F401
    from bson import ObjectId
    from pymongo.errors import BulkWriteError, PyMongoError
except ImportError:
    pymongo = None
    ObjectId = None
    BulkWriteError = Exception
    PyMongoError = Exception

if pymongo is not None:
    from fake_mongo import test_database

    from database import products as store
    from database import serving, speed
    from database.serving import ServingResolver


class TopicAllowlistTests(unittest.TestCase):
    """P4.1: one explicit allowlist, exact matches only (no pymongo needed)."""

    def test_exact_members_only(self):
        self.assertEqual(
            set(EXPERIMENT_TOPICS),
            {"quality_replay_raw", "quality_replay_normal", "quality_replay_noisy"})
        self.assertEqual(check_experiment_topics(["quality_replay_noisy"]),
                         ("quality_replay_noisy",))
        for bad in ("quality_replay_noisy_extra", "quality_replay_", "air_quality_raw",
                    "quality_replay_raw2"):
            with self.subTest(topic=bad), self.assertRaises(ValueError):
                check_experiment_topics([bad])
        with self.assertRaises(ValueError):
            check_experiment_topics("quality_replay_raw")
        with self.assertRaises(ValueError):
            check_experiment_topics([])

    def test_deployment_and_jobs_share_the_list(self):
        from pathlib import Path

        script = Path(__file__).parents[1] / "deploy/k3s/config/create-topics.sh"
        line = next(row for row in script.read_text().splitlines()
                    if row.startswith("experiment="))
        self.assertEqual(set(line.split('"')[1].split()), set(EXPERIMENT_TOPICS))

    def test_v1_publisher_is_exact(self):
        from streaming.quality_replay import publish_replay

        with self.assertRaises(ValueError):
            publish_replay(".", topic="quality_replay_raw_extra")

    @unittest.skipUnless(pymongo is not None, "pymongo is not installed")
    def test_v1_quality_job_is_exact(self):
        from streaming.quality_spark import parser, validate_args

        args = parser().parse_args(
            ["--run-id", "r", "--database", "exp_db", "--topic", "quality_replay_raw_extra"])
        with self.assertRaises(ValueError):
            validate_args(args, {})

    def test_config_rejects_wrong_topics(self):
        from speed_support import SpeedConfig

        with self.assertRaises(ValueError):
            SpeedConfig(scope="experiment", run_id="r", rule_version=RULE,
                        topics=("air_quality_raw",), epochs={}, query="q", checkpoint_version="v")
        with self.assertRaises(ValueError):
            SpeedConfig(scope="live", run_id="r", rule_version=RULE,
                        topics=("air_quality_raw",), epochs={"air_quality_raw": "e"},
                        query="q", checkpoint_version="v")


class BatchOutputPathTests(unittest.TestCase):
    """Known issue 3: the K3s Job passed a path that already held the four parts."""

    def test_base_root_and_complete_path_give_the_same_directory(self):
        from streaming.quality_batch import output_directory

        manifest = {"scope": "live", "run_id": "live", "rule_version": "rules-v2"}
        expected = "hdfs://nn:8020/urban-air/batch/live/live/rules-v2/g1"
        self.assertEqual(output_directory("hdfs://nn:8020/urban-air/batch", manifest, "g1"),
                         expected)
        self.assertEqual(output_directory(expected + "/", manifest, "g1"), expected)
        # A different generation or run is never mistaken for the complete form.
        self.assertEqual(output_directory(expected, manifest, "g2"), expected + "/live/live/rules-v2/g2")


@unittest.skipIf(pymongo is None, "pymongo is not installed")
class RunAdminTests(unittest.TestCase):
    def test_register_run_writes_both_modes_once(self):
        from fake_mongo import FakeDatabase

        from streaming.run_admin import register_run

        run = {"comparison_id": "pc-1", "rule_version": RULE, "snapshot_id": "a" * 64,
               "runs": {"normal": {"run_id": "pc-1-normal", "topic": "quality_replay_normal"},
                        "noisy": {"run_id": "pc-1-noisy", "topic": "quality_replay_noisy"}}}
        db = FakeDatabase("experiment_test")
        stored = register_run(db, run, injector_version="injector-v3-multisource")
        self.assertEqual([d["mode"] for d in stored], ["noisy", "normal"])
        register_run(db, run)  # repeating changes nothing
        self.assertEqual(db.experiment_runs.count_documents({}), 2)
        self.assertEqual(db.experiment_runs.find_one({"_id": "pc-1-noisy"})["injector_version"],
                         "injector-v3-multisource")
        with self.assertRaises(ValueError):
            register_run(db, run, mode="other")


@unittest.skipIf(pymongo is None, "pymongo is not installed")
class SpeedCase(unittest.TestCase):
    def setUp(self):
        self.db, cleanup = test_database()
        self.addCleanup(cleanup)
        store.initialize_products(self.db, "live")
        speed.initialize_speed(self.db, "live")
        self.config = live_config()

    def run_batch(self, records, batch_id=0, *, config=None, **options):
        return run_batch(source(records), config or self.config, factory(self.db), batch_id,
                         clock=lambda: CLOCK, **options)

    def products(self):
        return speed_products(self.db)

    def assert_parity(self, records):
        assert_close(self, self.products(), reference(records))

    def key(self, station=1, n=0):
        return serving.pm25_ref(f"openaq:{station}", hour(n))["key"]


class ParityTests(SpeedCase):
    def test_rich_input_matches_the_batch_reference(self):
        records = rich_live()
        self.run_batch(records, partitions=3)
        self.assertGreater(len(self.products()), 40)
        self.assert_parity(records)

    def test_order_and_partitioning_do_not_change_products(self):
        records = rich_live()
        expected = reference(records)
        for seed, partitions in ((1, 1), (2, 2), (3, 5)):
            with self.subTest(seed=seed, partitions=partitions):
                db, cleanup = test_database()
                self.addCleanup(cleanup)
                store.initialize_products(db, "live")
                speed.initialize_speed(db, "live")
                shuffled = list(source(records))
                random.Random(seed).shuffle(shuffled)
                run_batch(shuffled, self.config, factory(db), 0, partitions=partitions,
                          clock=lambda: CLOCK)
                assert_close(self, speed_products(db), expected)

    def test_split_into_micro_batches_in_any_order(self):
        records = rich_live()
        chunks = [records[i::4] for i in range(4)]
        for number, order in enumerate(([0, 1, 2, 3], [3, 1, 0, 2])):
            db, cleanup = test_database()
            self.addCleanup(cleanup)
            store.initialize_products(db, "live")
            speed.initialize_speed(db, "live")
            for batch_id, index in enumerate(order):
                run_batch(source(chunks[index]), self.config, factory(db), batch_id,
                          clock=lambda: CLOCK)
            with self.subTest(order=order):
                assert_close(self, speed_products(db), reference(records))
            self.assertEqual(db.speed_batches.count_documents({}), 4, number)


class CorrectionTests(SpeedCase):
    def test_null_correction_retracts_the_mean(self):
        first = live([pm25(1, "a", 5, 10.0), pm25(1, "b", 5, 20.0)])
        self.run_batch(first)
        self.assertEqual(self.products()[self.key(1, 5)]["value_ug_m3"], 15.0)
        later = [{**r, "offset": r["offset"] + 10} for r in live(
            [pm25(1, "a", 5, None, collected=10)])]
        self.run_batch(later, 1)
        product = self.products()[self.key(1, 5)]
        self.assertEqual((product["value_ug_m3"], product["usable_count"],
                          product["observation_count"]), (20.0, 1, 2))
        # Both sensors null: the hour stays a row with an explicit null value.
        both = [{**r, "offset": r["offset"] + 20} for r in live(
            [pm25(1, "b", 5, None, collected=10)])]
        self.run_batch(both, 2)
        product = self.products()[self.key(1, 5)]
        self.assertEqual((product["value_ug_m3"], product["usable"]), (None, False))
        self.assert_parity(first + later + both)

    def test_late_correction_recomputes_the_warnings_of_later_hours(self):
        """A flatline at hour 3 exists only while hours 0-2 are equal to it."""
        flat = live([pm25(1, "a", n, 10.0) for n in range(4)])
        self.run_batch(flat)
        self.assertEqual(self.products()[self.key(1, 3)]["warnings"], ["flatline"])
        fix = [{**r, "offset": r["offset"] + 10} for r in live(
            [pm25(1, "a", 1, 55.0, collected=30)])]
        self.run_batch(fix, 1)
        self.assertEqual(self.products()[self.key(1, 3)]["warnings"], [])
        self.assertEqual(self.products()[self.key(1, 1)]["value_ug_m3"], 55.0)
        self.assert_parity(flat + fix)

    def test_a_missing_weather_variable_keeps_the_others(self):
        values = {"temperature_2m": 21.5, "relative_humidity_2m": 40, "surface_pressure": 1000,
                  "wind_speed_10m": 2, "wind_direction_10m": 90, "precipitation": None}
        records = live(wx=[weather(1, 3, values)])
        self.run_batch(records)
        (product,) = self.products().values()
        variables = {v["name"]: v for v in product["vintages"][0]["variables"]}
        self.assertTrue(variables["temperature_2m"]["usable"])
        self.assertFalse(variables["precipitation"]["usable"])
        self.assertEqual(variables["temperature_2m"]["value"], 21.5)
        self.assert_parity(records)

    def test_coverage_stays_unknown_or_within_bounds(self):
        from batch_support import catalog
        from streaming.quality.coverage import parse_catalog

        parsed = tuple(parse_catalog(catalog(stations=(1,), sensors=("a", "b"))))
        config = live_config(catalog=parsed, catalog_version="cat-1")
        self.run_batch(live([pm25(1, "a", 0, 10.0), pm25(2, "a", 0, 5.0)]), config=config)
        products = self.products()
        self.assertEqual(products[self.key(1, 0)]["coverage"], 0.5)
        self.assertIsNone(products[self.key(2, 0)]["coverage"])
        self.assertEqual(products[self.key(2, 0)]["coverage_reason"], "station_not_in_catalog")
        for product in (p for p in products.values() if "coverage" in p):
            self.assertTrue(product["coverage"] is None or 0 <= product["coverage"] <= 1)
        # The key now requires this catalog: a batch generation built without it is
        # not served for it.
        dependency = speed.dependency(self.db, scope="live", run_id="live", key=self.key(1, 0))
        self.assertEqual(dependency["catalog_version"], "cat-1")


class DuplicateAndRecoveryTests(SpeedCase):
    def test_replaying_a_batch_changes_no_logical_count(self):
        records = rich_live()
        self.run_batch(records)
        facts = self.db.speed_facts.count_documents({})
        products = self.products()
        document = self.db.speed_batches.find_one({})
        self.assertGreater(document["facts_written"], 0)
        again = self.run_batch(records)  # Spark retry of the same micro-batch
        self.assertEqual(self.db.speed_facts.count_documents({}), facts)
        assert_close(self, self.products(), products)
        self.assertEqual(again["facts_written"], 0)
        self.assertEqual(again["duplicates"], document["duplicates"])
        self.assertEqual(self.db.speed_batches.count_documents({}), 1)
        self.assertEqual(self.db.speed_batches.find_one({})["attempts"], 2)

    def test_duplicate_deliveries_at_new_offsets_write_nothing(self):
        records = live([pm25(1, "a", 0, 10.0), pm25(1, "b", 0, 12.0)])
        self.run_batch(records)
        before = (self.db.speed_facts.count_documents({}),
                  self.db.key_dependencies.find_one(
                      {"key": self.key(1, 0)})["input_version"])
        copies = [{**r, "offset": r["offset"] + 100} for r in records]
        result = self.run_batch(copies, 1)
        self.assertEqual(result["duplicates"], 2)
        self.assertEqual(result["keys"]["affected"], 0)
        after = (self.db.speed_facts.count_documents({}),
                 self.db.key_dependencies.find_one({"key": self.key(1, 0)})["input_version"])
        self.assertEqual(before, after)
        self.assertEqual(self.products()[self.key(1, 0)]["observation_count"], 2)

    def test_partial_write_leaves_the_key_pending_and_a_retry_completes(self):
        records = live([pm25(1, "a", 0, 10.0), pm25(1, "b", 0, 14.0)])
        real = self.db.speed_facts.insert_one
        calls = []

        def crash_once(document):
            calls.append(document["_id"])
            if len(calls) == 2:
                raise PyMongoError("connection lost")
            return real(document)

        self.db.speed_facts.insert_one = crash_once
        with self.assertRaises(PyMongoError):
            self.run_batch(records)
        self.db.speed_facts.insert_one = real
        # The change was registered before its fact: the key must not look current.
        dependency = speed.dependency(self.db, scope="live", run_id="live", key=self.key(1, 0))
        self.assertTrue(dependency["pending"])
        self.assertIsNone(serving.begin_recompute(
            self.db, scope="live", run_id="live", key=self.key(1, 0)))
        rows = ServingResolver(self.db).history(
            scope="live", run_id=None, station_id="openaq:1", start=hour(0), end=hour(2),
            limit=10)["rows"]
        self.assertEqual([r["status"] for r in rows], ["recomputing"])
        # Spark re-runs the micro-batch from the checkpoint.
        self.run_batch(records)
        self.assertEqual(self.products()[self.key(1, 0)]["value_ug_m3"], 12.0)
        self.assertEqual(speed.dependency(
            self.db, scope="live", run_id="live", key=self.key(1, 0))["pending"], [])
        self.assert_parity(records)

    def test_one_record_registers_all_its_keys_with_two_grouped_writes(self):
        # Hours 1..24 already exist, so correcting hour 0 affects 25 keys.
        self.run_batch(live([pm25(1, "a", n, 10.0 + n) for n in range(25)]))
        writes = []
        with mock.patch.object(serving, "UpdateOne", wraps=serving.UpdateOne) as built:
            for name in ("register_changes", "mark_all_applied"):
                real = getattr(serving, name)
                patcher = mock.patch.object(
                    serving, name, side_effect=lambda *a, _n=name, _r=real, **k: (
                        writes.append((_n, len(k.get("refs") or k.get("keys")))), _r(*a, **k))[1])
                patcher.start()
                self.addCleanup(patcher.stop)
            late = [{**r, "offset": 500} for r in live([pm25(1, "b", 0, 30.0)])]
            self.run_batch(late, 1)
        self.assertEqual(writes, [("register_changes", 25), ("mark_all_applied", 25)])
        self.assertEqual(built.call_count, 50)
        self.assertEqual(self.db.key_dependencies.count_documents({"pending": []}), 25)
        self.assertEqual(self.products()[self.key(1, 0)]["value_ug_m3"], 20.0)

    def test_retry_after_a_partly_applied_group_registers_every_key_once(self):
        refs = [serving.pm25_ref("openaq:1", hour(n)) for n in range(4)]
        change = {"scope": "live", "run_id": "live", "topic": "air_quality_raw",
                  "topic_epoch": "e", "partition": 0, "offset": 7}
        for ref in (refs[1], refs[3]):  # what a crash inside the grouped write can leave
            serving.register_change(self.db, ref=ref, **change)
        for _ in range(2):  # the retry, and a retry of the retry
            identity = serving.register_changes(self.db, refs=refs, **change)
            for ref in refs:
                held = speed.dependency(self.db, scope="live", run_id="live", key=ref["key"])
                self.assertEqual((held["pending"], held["input_version"], held["dirty"]),
                                 ([identity], 1, True))
        serving.mark_all_applied(self.db, scope="live", run_id="live",
                                 keys=[r["key"] for r in refs], change_id=identity)
        self.assertEqual(self.db.key_dependencies.count_documents({"pending": []}), 4)

    def test_a_grouped_write_never_hides_another_database_error(self):
        details = ({"writeErrors": [{"index": 0, "code": 121, "errmsg": "validation"}]},
                   {"writeErrors": [{"index": 0, "code": 11000, "errmsg": "duplicate"}],
                    "writeConcernErrors": [{"code": 64, "errmsg": "journal"}]},
                   {"writeErrors": [], "writeConcernErrors": [{"code": 64, "errmsg": "x"}]})
        for detail in details:
            database = mock.MagicMock()
            database.key_dependencies.bulk_write.side_effect = BulkWriteError(detail)
            with self.subTest(detail=detail), self.assertRaises(BulkWriteError):
                serving.register_changes(
                    database, scope="live", run_id="live",
                    refs=[serving.pm25_ref("openaq:1", hour(0))], topic="air_quality_raw",
                    topic_epoch="e", partition=0, offset=1)

    def test_failed_key_stays_dirty_and_is_retried_by_the_next_batch(self):
        records = live([pm25(1, "a", 0, 10.0)])
        real = serving.publish_speed

        def broken(*args, **kwargs):
            raise PyMongoError("primary stepped down")

        serving.publish_speed = broken
        try:
            result = self.run_batch(records)
        finally:
            serving.publish_speed = real
        self.assertEqual((result["keys"]["failed"], result["dirty_backlog"]), (1, 1))
        self.assertEqual(self.products(), {})
        result = self.run_batch([], 1)  # no new input: only the retry list
        self.assertEqual((result["keys"]["dirty_retried"], result["keys"]["published"],
                          result["dirty_backlog"]), (1, 1, 0))
        self.assertEqual(self.products()[self.key(1, 0)]["value_ug_m3"], 10.0)


class ConcurrentRecomputeTests(SpeedCase):
    def test_publish_is_refused_when_the_version_moved(self):
        self.run_batch(live([pm25(1, "a", 0, 10.0)]))
        identity = {"scope": "live", "run_id": "live"}
        key = self.key(1, 0)
        stale = serving.begin_recompute(self.db, **identity, key=key)
        # A newer input is registered while the old recompute is still running.
        serving.register_change(
            self.db, **identity, ref=serving.pm25_ref("openaq:1", hour(0)),
            topic="air_quality_raw", topic_epoch="epoch-1", partition=0, offset=50)
        self.assertFalse(serving.publish_speed(
            self.db, **identity, rule_version=RULE, input_version=stale["input_version"],
            product={"key": key, "value_ug_m3": 999.0}))
        self.assertNotEqual(self.products()[key]["value_ug_m3"], 999.0)

    def test_recompute_retries_after_a_concurrent_change_and_never_publishes_stale(self):
        from streaming import speed_core

        self.run_batch(live([pm25(1, "a", 0, 10.0)]))
        identity = {"scope": "live", "run_id": "live"}
        ref = serving.pm25_ref("openaq:1", hour(0))
        real = speed_core.compute_product
        moves = []

        def racing(db, config, ref_):
            product = real(db, config, ref_)
            if len(moves) < 1:  # another writer registers a change during the first read
                moves.append(serving.register_change(
                    db, **identity, ref=ref, topic="air_quality_raw", topic_epoch="epoch-1",
                    partition=0, offset=60 + len(moves)))
                serving.mark_applied(db, **identity, key=ref["key"], change_id=moves[-1])
            return product

        speed_core.compute_product = racing
        try:
            status, _ = speed_core.recompute_key(self.db, self.config, ref)
        finally:
            speed_core.compute_product = real
        self.assertEqual(status, "published")
        published = self.db.key_dependencies.find_one({"key": ref["key"]})
        self.assertEqual(published["speed"][RULE]["input_version"], published["input_version"])

        def always(db, config, ref_):
            product = real(db, config, ref_)
            moves.append(serving.register_change(
                db, **identity, ref=ref, topic="air_quality_raw", topic_epoch="epoch-1",
                partition=0, offset=100 + len(moves)))
            serving.mark_applied(db, **identity, key=ref["key"], change_id=moves[-1])
            return product

        speed_core.compute_product = always
        try:
            status, _ = speed_core.recompute_key(self.db, self.config, ref)
        finally:
            speed_core.compute_product = real
        self.assertEqual(status, "retry_stale")
        stale = self.db.key_dependencies.find_one({"key": ref["key"]})
        self.assertTrue(stale["dirty"])
        self.assertNotEqual(stale["speed"][RULE]["input_version"], stale["input_version"])
        # The resolver never serves that product as current.
        row = ServingResolver(self.db).history(
            scope="live", run_id=None, station_id="openaq:1", start=hour(0), end=hour(1),
            limit=5)["rows"][0]
        self.assertEqual((row["status"], row["value_ug_m3"]), ("recomputing", None))


class ServingTests(SpeedCase):
    def history(self, **options):
        return ServingResolver(self.db).history(
            scope="live", run_id=None, station_id="openaq:1", start=hour(0), end=hour(24),
            limit=100, **options)["rows"]

    def test_resolver_serves_speed_rows(self):
        records = live([pm25(1, "a", n, 10.0 + n) for n in range(5)])
        self.run_batch(records)
        rows = self.history()
        self.assertEqual([r["execution"] for r in rows], ["speed"] * 5)
        self.assertEqual([r["value_ug_m3"] for r in rows], [10.0, 11.0, 12.0, 13.0, 14.0])
        self.assertEqual({r["status"] for r in rows}, {"ready"})

    def test_batch_serves_up_to_its_cutoff_and_speed_after_it(self):
        from test_generations import KEY, hour_row, publish

        records = live([pm25(1, "a", n, 10.0 + n) for n in range(6)])
        self.run_batch(records)  # offsets 0..5
        # A batch generation that covers offsets 0..2 only.
        rows = [{**hour_row(n, 10.0 + n), "observation_count": 1} for n in range(3)]
        publish(self.db, "g1", rows, end=2)
        served = {r["hour_start"]: (r["execution"], r["value_ug_m3"]) for r in self.history()}
        self.assertEqual([served[hour(n)][0] for n in range(6)], ["batch"] * 3 + ["speed"] * 3)
        self.assertEqual(served[hour(4)], ("speed", 14.0))
        frontier = self.db.speed_frontiers.find_one({})["applied"]
        self.assertEqual(list(frontier.values()), [5])
        self.assertEqual(KEY["topic"], "air_quality_raw")

    def test_unusable_hour_is_an_explicit_null_row(self):
        self.run_batch(live([pm25(1, "a", 0, -5.0)]))
        (row,) = self.history()
        self.assertEqual((row["value_ug_m3"], row["usable"], row["status"]),
                         (None, False, "ready"))
        self.assertTrue(row["reason"])


class MetricsTests(SpeedCase):
    def test_one_document_and_one_log_line_per_batch(self):
        records = rich_live()
        document = self.run_batch(records, partitions=2)
        stored = self.db.speed_batches.find_one({"batch_id": 0})
        self.assertIsInstance(stored["_id"], ObjectId)
        self.assertIsNotNone(stored["_id"].generation_time)
        self.assertEqual(stored["batch_key"], "speed-live|v2|0")
        self.assertEqual(stored["input_rows"], len(records))
        self.assertEqual(stored["scope"], "live")
        decisions = stored["decisions"]
        self.assertEqual(decisions["accepted"] + decisions["quarantined"]
                         + stored["outcomes"]["rejected"] + stored["outcomes"]["not_processed"]
                         + stored["outcomes"]["other_run"], len(records))
        self.assertGreater(stored["outcomes"]["quarantined"], 0)
        self.assertEqual(stored["keys"]["recomputed"], stored["keys"]["affected"])
        self.assertEqual(stored["keys"]["published"], stored["keys"]["affected"])
        self.assertEqual(stored["dirty_backlog"], 0)
        self.assertEqual(stored["offsets"], [
            {"topic": topic, "partition": 0, "first_offset": 0,
             "last_offset": sum(1 for r in records if r["topic"] == topic) - 1}
            for topic in ("air_quality_raw", "source_catalog", "weather_raw")])
        line = json.loads(log_line(document))
        self.assertEqual(line["event"], "speed_batch")
        self.assertEqual(line["batch_key"], "speed-live|v2|0")
        self.assertEqual(line["input_rows"], len(records))
        self.assertEqual(line["created_at"], line["finished_at"])
        # ObjectId validator, unique batch_key index, and TTL index only on metrics.
        self.assertEqual(speed.VALIDATORS[speed.BATCHES]["$jsonSchema"]["properties"]["_id"],
                         {"bsonType": "objectId"})
        batch_indexes = {o["name"]: o for _, o in speed.INDEXES[speed.BATCHES]}
        self.assertTrue(batch_indexes["by_batch_key"].get("unique"))
        self.assertIsNotNone(batch_indexes["ttl"]["expireAfterSeconds"])
        self.assertFalse(any("expireAfterSeconds" in o for c, definitions in speed.INDEXES.items()
                             if c != speed.BATCHES for _, o in definitions))

    def test_source_age_and_processing_lag_are_independent(self):
        records = live([pm25(1, "a", 0, 10.0, collected=0)])  # captured 2026-01-03T00:00Z
        # Broker time is 01:30. Fresh processor (01:31), old source (91 minutes).
        fresh = self.run_batch(records)
        self.assertAlmostEqual(fresh["max_source_age_seconds"], 91 * 60, delta=1)
        self.assertAlmostEqual(fresh["max_processing_lag_seconds"], 60, delta=1)
        # Processor stuck for 3 hours on a record published just before: lag is large.
        late = run_batch(source(live([pm25(1, "a", 1, 10.0, collected=89)])), self.config,
                         factory(self.db), 1, clock=lambda: CLOCK + timedelta(hours=3))
        self.assertAlmostEqual(late["max_processing_lag_seconds"], 3 * 3600 + 60, delta=1)
        self.assertAlmostEqual(late["max_source_age_seconds"], 3 * 3600 + 2 * 60, delta=1)

    def test_only_product_topics_advance_the_frontier(self):
        other = live(other=[b"{}"])  # source_catalog
        self.run_batch(other)
        self.assertIsNone(self.db.speed_frontiers.find_one({}))


class ExperimentTests(unittest.TestCase):
    def setUp(self):
        if pymongo is None:
            self.skipTest("pymongo is not installed")
        self.db, cleanup = test_database()
        self.addCleanup(cleanup)
        store.initialize_products(self.db, "experiment")
        speed.initialize_speed(self.db, "experiment")
        self.config = experiment_config()

    def run_batch(self, records, batch_id=0, config=None):
        return run_batch(source(records), config or self.config, factory(self.db), batch_id,
                         clock=lambda: CLOCK)

    def items(self):
        from batch_support import pm25, weather

        return [("d1", "air_quality_raw", pm25(1, "a", 0, 10.0)),
                ("d2", "air_quality_raw", pm25(1, "b", 0, 20.0)),
                ("d3", "weather_raw", weather(1, 0)),
                ("d4", "air_quality_raw", b"{broken")]

    def test_paired_run_writes_decisions_products_catalog_and_run(self):
        records = wrapped("run-1", self.items(), foreign={"d2"})
        document = self.run_batch(records)
        self.assertEqual(document["outcomes"]["other_run"], 1)
        self.assertEqual(self.db.quality_decisions.count_documents({"run_id": "run-1"}), 3)
        self.assertEqual(self.db.quality_receipts.count_documents({}), 3)
        run = self.db.experiment_runs.find_one({"_id": "run-1"})
        self.assertEqual((run["mode"], run["comparison_id"], run["rule_version"]),
                         ("noisy", "c", RULE))
        self.assertEqual(len(run["snapshot_id"]), 64)
        self.assertEqual([s["_id"] for s in self.db.stations.find({})], ["openaq:1"])
        self.assertEqual(self.db.stations.find_one({})["parameter_names"], ["pm25"])
        products = speed_products(self.db, "experiment", "run-1")
        self.assertEqual(len(products), 2)  # one PM2.5 hour and one weather key
        # The quarantined inner payload is a decision, not a rejection.
        reasons = {json.loads(d["decision_json"])["disposition"]
                   for d in self.db.quality_decisions.find({})}
        self.assertEqual(reasons, {"accepted", "quarantined"})

    def test_matches_the_batch_reference_and_is_replay_safe(self):
        records = wrapped("run-1", self.items() + [
            ("d5", "air_quality_raw", pm25(1, "a", 0, None, collected=5))])
        self.run_batch(records)
        before = (self.db.quality_decisions.count_documents({}), self.db.speed_facts.count_documents({}))
        assert_close(self, speed_products(self.db, "experiment", "run-1"),
                     reference(records, dataset="experiment", run_id="run-1"))
        self.run_batch(records)
        self.assertEqual(before, (self.db.quality_decisions.count_documents({}),
                                  self.db.speed_facts.count_documents({})))
        # Republishing the run adds receipts, never decisions or facts.
        again = [{**r, "offset": r["offset"] + 50} for r in records]
        result = self.run_batch(again, 1)
        self.assertGreater(result["duplicates"], 0)
        self.assertEqual(self.db.quality_decisions.count_documents({}), before[0])
        self.assertEqual(self.db.quality_receipts.count_documents({}), 2 * before[0])

    def test_conflicting_redelivery_and_invalid_wrapper_are_rejections(self):
        from batch_support import pm25, record

        first = wrapped("run-1", [("d1", "air_quality_raw", pm25(1, "a", 0, 10.0))])
        other = wrapped("run-1", [("d1", "air_quality_raw", pm25(1, "a", 0, 99.0))])
        other = [{**other[0], "offset": 5}]
        bad = [record("quality_replay_noisy", 6, b"not json", dataset="experiment",
                      run_id="run-1")]
        result = self.run_batch(first + other + bad)
        self.assertEqual((result["outcomes"]["conflicts"], result["outcomes"]["rejected"]), (1, 2))
        reasons = sorted(r["reason"] for r in self.db.quality_rejections.find({}))
        self.assertEqual(reasons, ["conflicting_redelivery", "invalid_wrapper"])
        (product,) = speed_products(self.db, "experiment", "run-1").values()
        self.assertEqual(product["value_ug_m3"], 10.0)

    def test_wrapper_v1_with_rules_v1_keeps_the_v1_decision_shape(self):
        from batch_support import pm25

        records = wrapped("run-1", [("d1", "air_quality_raw", pm25(1, "a", 0, 10.0))],
                          version=1)
        config = experiment_config(rule_version="rules-v1")
        self.run_batch(records, config=config)
        (decision,) = self.db.quality_decisions.find({})
        self.assertEqual(decision["rule_version"], "rules-v1")
        self.assertNotIn("domain", json.loads(decision["decision_json"]))
        (product,) = speed_products(self.db, "experiment", "run-1", "rules-v1").values()
        self.assertEqual(product["value_ug_m3"], 10.0)

    def test_api_reads_the_catalog_runs_and_quality_records(self):
        try:
            from api.repository import MongoRepository
        except ImportError:
            self.skipTest("api dependencies are not installed")
        self.run_batch(wrapped("run-1", self.items()))
        repository = MongoRepository({"experiment": self.db})
        self.assertEqual(repository.run_info(run_id="run-1")["mode"], "noisy")
        page = repository.stations(scope="experiment", run_id="run-1", country=None,
                                   query=None, limit=10, after=None)
        self.assertEqual([r["station_id"] for r in page["rows"]], ["openaq:1"])
        repository.station(scope="experiment", run_id="run-1", station_id="openaq:1")
        records = repository.quality_records(
            scope="experiment", run_id="run-1", domain=None, kind=None, reason=None,
            rule_version=None, limit=10, after=None)
        self.assertEqual(records["status"], "ready")
        self.assertEqual({r["domain"] for r in records["rows"]}, {"pm25", "weather"})
        rows = ServingResolver(self.db).history(
            scope="experiment", run_id="run-1", station_id="openaq:1", start=hour(0),
            end=hour(2), limit=5)["rows"]
        self.assertEqual([(r["execution"], r["value_ug_m3"]) for r in rows], [("speed", 15.0)])

    def test_a_run_id_cannot_change_its_comparison(self):
        speed.register_experiment_run(
            self.db, run_id="run-1", rule_version=RULE, comparison_id="c", mode="noisy")
        with self.assertRaises(ValueError):
            speed.register_experiment_run(
                self.db, run_id="run-1", rule_version=RULE, comparison_id="other", mode="noisy")
        speed.register_experiment_run(self.db, run_id="run-1", rule_version=RULE)

    def test_quarantined_only_run_registers_run_and_counts_redelivery(self):
        records = wrapped("run-1", [("d-bad", "air_quality_raw", b"{broken")])
        first = self.run_batch(records, batch_id=0)
        self.assertEqual(first["outcomes"]["quarantined"], 1)
        self.assertEqual(first["duplicates"], 0)
        run = self.db.experiment_runs.find_one({"_id": "run-1"})
        self.assertIsNotNone(run)
        self.assertEqual(run["mode"], "noisy")
        again = [{**r, "offset": r["offset"] + 10} for r in records]
        second = self.run_batch(again, batch_id=1)
        self.assertEqual(second["duplicates"], 1)
        self.assertEqual(self.db.quality_decisions.count_documents({"run_id": "run-1"}), 1)
        self.assertEqual(self.db.quality_receipts.count_documents({"run_id": "run-1"}), 2)


class IsolationTests(unittest.TestCase):
    def test_scopes_refuse_each_others_databases(self):
        if pymongo is None:
            self.skipTest("pymongo is not installed")
        from fake_mongo import FakeDatabase

        with self.assertRaises(ValueError):
            speed.initialize_speed(FakeDatabase("urban_air_quality"), "experiment")
        with self.assertRaises(ValueError):
            speed.initialize_speed(FakeDatabase("urban_air_quality_quality"), "live")
        live_db = FakeDatabase("urban_air_quality")
        live_db.measurements.insert_one({"_id": "x"})
        with self.assertRaises(ValueError):
            speed.initialize_speed(live_db, "experiment")


if __name__ == "__main__":
    unittest.main()
