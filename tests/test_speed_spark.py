"""The Spark speed job against the plain-Python reference, on small synthetic batches.

Executors are separate Python processes, so the stores here are file-backed fakes
(``speed_support.SharedDatabase``) that every process can open; no MongoDB or Kafka is
needed. Streaming tests read a file source with the same columns as the Kafka source
and run ``process_batch`` as ``foreachBatch`` with a real checkpoint, including a
crash in the middle of a micro-batch and a restart from that checkpoint.
"""

import base64
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from batch_support import hour, live, pm25, rich_live, wrapped
from speed_support import (
    RULE, SharedDatabase, SharedRepositoryFactory, assert_close, experiment_config, live_config,
    reference, source, speed_products,
)

try:
    import pymongo  # noqa: F401
    from bson import ObjectId
    import pyspark  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest("pyspark/pymongo is not installed") from error
if shutil.which("java") is None or subprocess.run(["java", "-version"], capture_output=True).returncode:
    raise unittest.SkipTest("Java is not available")

from database import products as store
from database import serving, speed
from database.serving import ServingResolver
from streaming.speed import process_batch

SCHEMA = ("topic string, partition int, offset long, timestamp timestamp, key binary, "
          "value binary")
STREAM_SCHEMA = ("topic string, partition int, offset long, timestamp string, key string, "
                 "value string")
spark = None


def setUpModule():
    global spark
    from pyspark.sql import SparkSession

    try:
        spark = (
            SparkSession.builder.master("local[2]").appName("speed-tests")
            .config("spark.driver.memory", "1g").config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2").config("spark.default.parallelism", "2")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate()
        )
    except Exception as error:  # e.g. a Java release this Spark cannot run on
        raise unittest.SkipTest(f"Spark does not start: {error}") from error
    spark.sparkContext.setLogLevel("ERROR")


def tearDownModule():
    if spark is not None:
        spark.stop()


class SparkSpeedCase(unittest.TestCase):
    scope = "live"

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)
        self.db = self.database("state")
        self.factory = SharedRepositoryFactory(str(Path(self.root) / "state"))
        store.initialize_products(self.db, self.scope)
        speed.initialize_speed(self.db, self.scope)

    def database(self, name):
        return SharedDatabase(str(Path(self.root) / name), name="shared_test")

    def frame(self, records, partitions=3):
        return spark.createDataFrame(
            [tuple(r[f] for f in ("topic", "partition", "offset", "timestamp", "key", "value"))
             for r in source(records)], SCHEMA).repartition(partitions)

    def batch(self, records, batch_id=0, config=None, **options):
        return process_batch(
            self.frame(records), batch_id, config=config or live_config(),
            repository_factory=self.factory, project=False, **options)


class ParityTests(SparkSpeedCase):
    def test_spark_matches_the_batch_reference(self):
        records = rich_live()
        document = self.batch(records)
        expected = reference(records)
        self.assertGreater(len(expected), 40)
        assert_close(self, speed_products(self.db), expected)
        self.assertEqual(document["input_rows"], len(records))
        self.assertEqual(document["keys"]["published"], document["keys"]["affected"])
        self.assertEqual(document["dirty_backlog"], 0)
        stored = self.db.speed_batches.find_one({"batch_id": 0})
        self.assertIsInstance(stored["_id"], ObjectId)
        self.assertEqual(stored["batch_key"], "speed-live|v2|0")
        self.assertEqual(stored["decisions"], document["decisions"])

    def test_spark_equals_the_local_engine(self):
        from batch_support import rich_live as records_of
        from fake_mongo import FakeDatabase
        from speed_support import CLOCK, factory

        from streaming.speed_core import run_batch

        records = records_of()
        local = FakeDatabase("local_test")
        store.initialize_products(local, "live")
        speed.initialize_speed(local, "live")
        run_batch(source(records), live_config(), factory(local), 0, partitions=2,
                  clock=lambda: CLOCK)
        self.batch(records)
        assert_close(self, speed_products(self.db), speed_products(local))
        self.assertEqual(self.db.speed_facts.count_documents({}),
                         local.speed_facts.count_documents({}))

    def test_resolver_serves_speed_rows_after_the_batch_cutoff(self):
        from test_generations import hour_row, publish

        records = live([pm25(1, "a", n, 10.0 + n) for n in range(6)])
        self.batch(records)
        publish(self.db, "g1", [hour_row(n, 10.0 + n) for n in range(3)], end=2)
        rows = ServingResolver(self.db).history(
            scope="live", run_id=None, station_id="openaq:1", start=hour(0), end=hour(24),
            limit=50)["rows"]
        self.assertEqual([r["execution"] for r in rows], ["batch"] * 3 + ["speed"] * 3)
        self.assertEqual([r["value_ug_m3"] for r in rows][3:], [13.0, 14.0, 15.0])
        self.assertEqual({r["status"] for r in rows}, {"ready"})

    def test_experiment_scope_on_spark(self):
        from batch_support import pm25, weather

        db = self.database("experiment")
        store.initialize_products(db, "experiment")
        speed.initialize_speed(db, "experiment")
        self.factory = SharedRepositoryFactory(db.path)
        items = [("d1", "air_quality_raw", pm25(1, "a", 0, 10.0)),
                 ("d2", "air_quality_raw", pm25(1, "b", 0, 20.0)),
                 ("d3", "weather_raw", weather(1, 0)),
                 ("d4", "air_quality_raw", b"{broken")]
        records = wrapped("run-1", items, foreign={"d2"})
        self.batch(records, config=experiment_config())
        assert_close(self, speed_products(db, "experiment", "run-1"),
                     reference(records, dataset="experiment", run_id="run-1"))
        self.assertEqual(db.quality_decisions.count_documents({}), 3)
        self.assertEqual(db.experiment_runs.count_documents({}), 1)
        self.assertEqual([s["_id"] for s in db.stations.find({})], ["openaq:1"])


class RecoveryTests(SparkSpeedCase):
    def test_replayed_micro_batch_changes_no_logical_count(self):
        records = rich_live()
        self.batch(records)
        facts = self.db.speed_facts.count_documents({})
        products = speed_products(self.db)
        again = self.batch(records)  # what Spark does after a crash before the commit
        self.assertEqual(self.db.speed_facts.count_documents({}), facts)
        self.assertEqual(again["facts_written"], 0)
        assert_close(self, speed_products(self.db), products)
        self.assertEqual(self.db.speed_batches.count_documents({}), 1)

    def test_crash_in_the_middle_of_a_batch_then_retry(self):
        records = rich_live()
        self.db.inject_fault("speed_facts", "insert_one", 7)
        with self.assertRaises(Exception):  # noqa: B017 - Py4J/Python worker error
            self.batch(records)
        partial_facts = self.db.speed_facts.count_documents({})
        self.assertGreater(partial_facts, 0)
        self.assertEqual(self.db.speed_batches.count_documents({}), 0)
        pending = [d["key"] for d in self.db.key_dependencies.find({}) if d["pending"]]
        self.assertTrue(pending, "the crash must leave registered but unapplied changes")
        # Nothing pending is served as current.
        rows = ServingResolver(self.db).history(
            scope="live", run_id=None, station_id="openaq:1", start=hour(0), end=hour(40),
            limit=100)["rows"]
        self.assertTrue(all(r["status"] == "recomputing" for r in rows
                            if r["key"] in pending))
        self.batch(records)  # the retry
        assert_close(self, speed_products(self.db), reference(records))
        self.assertFalse([d for d in self.db.key_dependencies.find({}) if d["pending"]])
        clean = self.database("clean")
        store.initialize_products(clean, "live")
        speed.initialize_speed(clean, "live")
        process_batch(self.frame(records), 0, config=live_config(),
                      repository_factory=SharedRepositoryFactory(clean.path), project=False)
        self.assertEqual(self.db.speed_facts.count_documents({}),
                         clean.speed_facts.count_documents({}))

    def test_streaming_query_crashes_and_restarts_from_its_checkpoint(self):
        from pyspark.sql import functions as F

        records = rich_live()
        data = Path(self.root, "input")
        data.mkdir()
        chunks = [records[i::3] for i in range(3)]
        for number, chunk in enumerate(chunks):
            lines = [json.dumps({
                "topic": r["topic"], "partition": r["partition"], "offset": r["offset"],
                "timestamp": r["kafka_timestamp"].isoformat(), "key": None,
                "value": None if r["value"] is None else base64.b64encode(r["value"]).decode()})
                for r in chunk]
            (data / f"part-{number}.json").write_text("\n".join(lines))
        checkpoint = str(Path(self.root, "checkpoint"))
        config = live_config()
        state = {"armed": True}

        def handler(frame, batch_id):
            if state["armed"] and batch_id == 1:
                state["armed"] = False
                self.db.inject_fault("speed_facts", "insert_one", 3)
            process_batch(frame, batch_id, config=config, repository_factory=self.factory,
                          project=False)

        def run():
            stream = (
                spark.readStream.schema(STREAM_SCHEMA).option("maxFilesPerTrigger", 1)
                .json(str(data))
                .select("topic", "partition", "offset",
                        F.to_timestamp("timestamp").alias("timestamp"),
                        F.col("key").cast("binary").alias("key"),
                        F.unbase64("value").alias("value"))
            )
            query = (stream.writeStream.option("checkpointLocation", checkpoint)
                     .foreachBatch(handler).trigger(availableNow=True).start())
            query.awaitTermination()

        with self.assertRaises(Exception):  # noqa: B017 - StreamingQueryException
            run()
        self.assertEqual(self.db.speed_batches.count_documents({}), 1)  # only batch 0 finished
        run()  # restart: Spark replays the uncommitted batch 1, then batch 2
        ids = sorted(d["batch_id"] for d in self.db.speed_batches.find({}))
        self.assertEqual(ids, [0, 1, 2])
        assert_close(self, speed_products(self.db), reference(records))
        total = sum(d["input_rows"] for d in self.db.speed_batches.find({}))
        self.assertEqual(total, len(records))
        # The frontier ended at the last offset of each product topic partition.
        frontier = self.db.speed_frontiers.find_one({})["applied"]
        last = {t: max(r["offset"] for r in records if r["topic"] == t)
                for t in ("air_quality_raw", "weather_raw")}
        self.assertEqual(sorted(frontier.values()), sorted(last.values()))
        self.assertEqual(serving.speed_covers(self.db, "live", "live", [
            {"topic": t, "topic_epoch": "epoch-1", "partition": 0, "end_offset": o}
            for t, o in last.items()]), True)
        self.assertEqual(RULE, "rules-v2")


if __name__ == "__main__":
    unittest.main()
