"""Spark batch against the plain-Python reference, on small generated archives.

Needs pyspark and Java. Publication tests also need TEST_MONGO_URI (a disposable
MongoDB); see docs/batch-serving.md for a memory-limited way to run all of them.
"""

import copy
import hashlib
import json
import os
import random
import shutil
import subprocess
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest import mock

from batch_support import (
    catalog, cutoff_document, hour, live, mappings, pm25, record, rich_live, weather, wrapped,
)

try:
    import pyspark  # noqa: F401
    import pymongo  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest("pyspark/pymongo is not installed") from error
if shutil.which("java") is None or subprocess.run(["java", "-version"], capture_output=True).returncode:
    raise unittest.SkipTest("Java is not available")

from streaming.batch_input import BatchContext, InputError
from streaming.products import build_products, order_text
from streaming.quality_batch import build_frames, main, output_directory, rebuild_quality_views

MONGO = os.getenv("TEST_MONGO_URI")
ARCHIVE_SCHEMA = (
    "dataset string, run_id string, topic string, topic_epoch string, partition int, "
    "offset long, key binary, value binary, headers array<struct<key:string,value:binary>>, "
    "kafka_timestamp timestamp, captured_at timestamp, value_sha256 string"
)
spark = None


def setUpModule():
    global spark
    from pyspark.sql import SparkSession

    try:
        spark = (
            SparkSession.builder.master("local[2]").appName("batch-tests")
            .config("spark.driver.memory", "1g").config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate()
        )
    except Exception as error:  # e.g. a Java release this Spark cannot run on
        raise unittest.SkipTest(f"Spark does not start: {error}") from error
    spark.sparkContext.setLogLevel("ERROR")


def tearDownModule():
    if spark is not None:
        spark.stop()


def as_tuples(rows):
    return [tuple(r[name.split()[0]] for name in ARCHIVE_SCHEMA.replace("<key:string,value:binary>", "").split(", "))
            for r in rows]


def write_archive(root, rows, *, parts=2, cutoff_rows=None, manifest_id="m1"):
    """Write interface-B Parquet and return its interface-A cutoff document."""
    files = []
    for topic in sorted({r["topic"] for r in rows}):
        of_topic = [r for r in rows if r["topic"] == topic]
        for part in range(parts):
            chunk = of_topic[part::parts]
            if not chunk:
                continue
            first = chunk[0]
            path = (f"raw/{first['dataset']}/{first['run_id']}/{topic}/date=2026-01-03/"
                    f"{manifest_id}-{part}-{uuid.uuid4().hex[:6]}.parquet")
            scratch = Path(root) / f"tmp-{uuid.uuid4().hex}"
            spark.createDataFrame(as_tuples(chunk), ARCHIVE_SCHEMA).coalesce(1).write.parquet(str(scratch))
            (source,) = scratch.glob("part-*.parquet")
            target = Path(root) / path
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(source, target)
            shutil.rmtree(scratch)
            files.append({"path": path, "record_count": len(chunk), "topic": topic,
                          "sha256": hashlib.sha256(target.read_bytes()).hexdigest()})
    return cutoff_document(cutoff_rows or rows, files, manifest_id=manifest_id)


class SparkCase(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)

    def frames(self, rows, *, cutoff_rows=None, rule="rules-v2", context=None, **options):
        cutoff = write_archive(self.root, rows, cutoff_rows=cutoff_rows, **options)
        return build_frames(spark, archive_root=self.root, cutoff=cutoff, rule_version=rule,
                            context=context or BatchContext()), cutoff

    def assert_close(self, actual, expected, path=""):
        if isinstance(expected, dict):
            self.assertEqual(set(actual), set(expected), path)
            for key in expected:
                self.assert_close(actual[key], expected[key], f"{path}.{key}")
        elif isinstance(expected, list):
            self.assertEqual(len(actual), len(expected), path)
            for i, (a, e) in enumerate(zip(actual, expected)):
                self.assert_close(a, e, f"{path}[{i}]")
        elif isinstance(expected, float):
            self.assertAlmostEqual(actual, expected, 9, path)
        else:
            self.assertEqual(actual, expected, path)

    def assert_parity(self, rows, *, cutoff_rows=None, rule="rules-v2", context=None):
        from streaming.spark_products import transport_counts

        context = context or BatchContext()
        frames, cutoff = self.frames(rows, cutoff_rows=cutoff_rows, rule=rule, context=context)
        expected = build_products(
            rows, cutoff["cutoff"], dataset=cutoff["dataset"], run_id=cutoff["run_id"],
            rule_version=rule, catalog=context.catalog, window=context.window)

        def collected(name, key):
            return sorted((r.asDict(recursive=True) for r in frames[name].collect()), key=key)

        self.assert_close(collected("pm25_hourly", lambda r: (r["station_id"], r["hour_start"])),
                          expected["pm25"], "pm25")
        self.assert_close(collected("weather", lambda r: r["key"]), expected["weather"], "weather")
        self.assert_close(
            collected("quality_summary", lambda r: (r["domain"], r["hour"] or "")),
            expected["summaries"], "summaries")
        self.assertEqual(transport_counts(frames["decisions"]), expected["transport"])
        return expected


class ParityTests(SparkCase):
    def test_rich_live_input(self):
        context = BatchContext(
            catalog={"schema_version": 1, "sensors": catalog()["sensors"] + catalog(
                stations=(2,), sensors=("a", "c"), active_from="2026-01-01T03:30:00Z",
                active_to="2026-01-01T20:00:00Z")["sensors"] + catalog(
                stations=(1,), sensors=("z",), cadence=None)["sensors"]},
            mappings=mappings((1, 2)), window_start=hour(-2), window_end=hour(32))
        expected = self.assert_parity(rich_live(), context=context)
        # The fixture must really exercise what parity claims to cover.
        self.assertEqual({w for r in expected["pm25"] for w in r["warnings"]}, {"spike", "flatline"})
        self.assertTrue(any(not r["usable"] for r in expected["pm25"]))
        self.assertTrue(any(r["coverage_reason"] for r in expected["pm25"]))
        self.assertTrue(any(len(w["vintages"]) > 1 for w in expected["weather"]))
        self.assertIn(("quarantine", "invalid_utf8"),
                      {(c["kind"], c["name"]) for s in expected["summaries"] for c in s["counts"]})

    def test_random_series_warnings(self):
        rng = random.Random(4043)
        air = [pm25(s, "a", n, rng.choice([5.0] * 12 + [6.0, 80.0, None]),
                    collected=rng.randrange(600))
               for s in (1, 2) for n in range(46) if rng.random() > 0.15]
        expected = self.assert_parity(live(air))
        self.assertEqual({w for r in expected["pm25"] for w in r["warnings"]}, {"spike", "flatline"})

    def test_order_duplicates_and_cutoff(self):
        rows = rich_live()
        late = [record("air_quality_raw", 1000, pm25(1, "a", 1, None, collected=99))]
        shuffled = rows + random.Random(1).sample(rows, 30) + late
        random.Random(2).shuffle(shuffled)
        self.assert_parity(shuffled, cutoff_rows=rows)

    def test_several_epochs_of_one_partition(self):
        rows = live([pm25(1, "a", n, 40.0) for n in range(3)])
        rows += [{**r, "topic_epoch": "epoch-2"} for r in live(
            [pm25(1, "a", 0, None, collected=5), pm25(1, "a", 1, 41.0, collected=5)])]
        late = [{**record("air_quality_raw", 2, pm25(1, "a", 2, None, collected=5)),
                 "topic_epoch": "epoch-2"}]  # within epoch-1's range, past epoch-2's
        expected = self.assert_parity(rows + late, cutoff_rows=rows)
        self.assertEqual([r["value_ug_m3"] for r in expected["pm25"]], [None, 41.0, 40.0])

    def test_experiment_wrappers(self):
        items = [(f"a{n}", "air_quality_raw", pm25(1, "a", n, 10.0 + n)) for n in range(4)]
        items += [(f"w{n}", "weather_raw", weather(1, n)) for n in range(3)]
        items += [items[0], ("a1", "air_quality_raw", pm25(1, "a", 1, 1.0, collected=9)),
                  ("x", "weather_raw", weather(1, 9)), ("bad", "air_quality_raw", b"nope")]
        rows = wrapped("run", items, foreign=("x",))
        for offset, value in enumerate((b"junk", None, b"junk"), len(rows)):
            rows.append(record("quality_replay_noisy", offset, value, dataset="experiment",
                               run_id="run"))
        expected = self.assert_parity(rows)
        self.assertEqual(expected["transport"]["rejected:conflicting_redelivery"], 1)
        self.assertEqual(expected["transport"]["redelivered"], 1)

    def test_wrapper_v1_and_rules_v1(self):
        rows = wrapped("run", [(f"a{n}", "air_quality_raw", pm25(1, "a", n, 4.0)) for n in range(3)],
                       version=1)
        self.assert_parity(rows, rule="rules-v1")
        self.assert_parity(rich_live(), rule="rules-v1")

    def test_no_products_at_all(self):
        self.assert_parity(live([b"broken"], other=[b"{}"]))


class AnalyticsTests(SparkCase):
    def test_features_join_and_rolling(self):
        air = [pm25(1, "a", n, float(n)) for n in (0, 1, 3)] + [pm25(9, "a", 0, 1.0)]
        frames, _ = self.frames(live(air, [weather(1, n) for n in (0, 1)]),
                                context=BatchContext(mappings=mappings()))
        rows = {(r["station_id"], r["hour_start"]): r for r in frames["hourly_features"].collect()}
        self.assertEqual(len(rows), 4)
        three = rows["openaq:1", order_text(hour(3))]
        self.assertAlmostEqual(three["pm25_mean_24h"], 4 / 3)
        self.assertIsNone(three["pm25_previous_hour"])  # hour 2 is missing, not hour 1's value
        self.assertIsNone(three["temperature_2m"])
        one = rows["openaq:1", order_text(hour(1))]
        self.assertEqual((one["pm25_previous_hour"], one["temperature_2m"]), (0.0, 19.5))
        self.assertIsNone(rows["openaq:9", order_text(hour(0))]["location_id"])

    def test_plans_show_the_intended_operators(self):
        from streaming.quality_batch import save_plans

        frames, _ = self.frames(rich_live(), context=BatchContext(
            mappings=mappings(), catalog=catalog()))
        path = Path(self.root) / "plans.txt"
        save_plans(frames, str(path))
        text = path.read_text()
        for operator in ("SortMergeJoin", "BroadcastHashJoin", "Window", "Generate"):
            self.assertIn(operator, text)


class ArchiveCheckTests(SparkCase):
    def assert_rejected(self, cutoff, message):
        with self.assertRaisesRegex(InputError, message):
            build_frames(spark, archive_root=self.root, cutoff=cutoff, rule_version="rules-v2",
                         context=BatchContext())

    def setUp(self):
        super().setUp()
        self.rows = live([pm25(1, "a", n, 1.0) for n in range(4)])

    def test_changed_file(self):
        cutoff = write_archive(self.root, self.rows)
        with open(Path(self.root) / cutoff["files"][0]["path"], "ab") as handle:
            handle.write(b"x")
        self.assert_rejected(cutoff, "checksum mismatch")

    def test_wrong_record_count(self):
        cutoff = write_archive(self.root, self.rows)
        cutoff["files"][0]["record_count"] += 1
        self.assert_rejected(cutoff, "record count")

    def test_missing_offsets(self):
        self.assert_rejected(write_archive(self.root, self.rows[:1] + self.rows[2:]), "whole cutoff")
        cutoff = write_archive(self.root, self.rows)
        cutoff["cutoff"][0]["end_offset"] += 1
        self.assert_rejected(cutoff, "whole cutoff")

    def test_conflicting_copies(self):
        other = record("air_quality_raw", 0, b"other")
        self.assert_rejected(write_archive(self.root, self.rows + [other]), "differ")

    def test_foreign_or_corrupt_records(self):
        for change in ({"run_id": "r"}, {"dataset": "experiment"}, {"value_sha256": "0" * 64}):
            rows = copy.deepcopy(self.rows)
            cutoff = write_archive(self.root, rows[:3])
            rows[3].update(change)
            extra = write_archive(self.root, [rows[3]])
            # Move the odd record's file under the live path, as a misfiled archive would.
            entry, = extra["files"]
            path = f"raw/live/live/air_quality_raw/{uuid.uuid4().hex}.parquet"
            shutil.move(Path(self.root) / entry["path"], Path(self.root) / path)
            cutoff["files"].append({**entry, "path": path})
            self.assert_rejected(cutoff, "another scope or with a bad checksum")


@unittest.skipUnless(MONGO, "TEST_MONGO_URI is not set")
class PublicationTests(SparkCase):
    def setUp(self):
        super().setUp()
        from database import MongoDB

        self.name = f"p5test_{uuid.uuid4().hex[:12]}"
        self.mongo = MongoDB(MONGO, self.name)
        self.addCleanup(self.mongo.close)
        self.addCleanup(lambda: self.mongo.client.drop_database(self.name))

    def rebuild(self, generation, cutoff, **options):
        return rebuild_quality_views(spark, **{
            "archive_root": self.root, "cutoff": cutoff, "output_path": f"{self.root}/batch",
            "mongo_uri": MONGO, "database": self.name, "generation": generation,
            "rule_version": "rules-v2", **options})

    def resolver(self):
        from database.serving import ServingResolver

        return ServingResolver(self.mongo.db)

    def history(self):
        result = self.resolver().history(scope="live", run_id=None, station_id="openaq:1",
                                         start=hour(0), end=hour(48), limit=100)
        return result["generation_id"], {r["hour_start"]: r["value_ug_m3"] for r in result["rows"]}

    def test_end_to_end_with_retry_and_corrections(self):
        rows = rich_live()
        first = write_archive(self.root, rows)
        done = self.rebuild("g1", first, context=BatchContext(
            catalog=catalog((1, 2)), mappings=mappings((1, 2)),
            window_start=hour(0), window_end=hour(48)))
        self.assertEqual(done["status"], "validated")
        generation, values = self.history()
        self.assertEqual((generation, values[hour(5)], values[hour(6)]), ("g1", None, 11.0 + 42 % 5))
        before = list(self.mongo.db.batch_hourly_views.find().sort("_id", 1))
        self.assertEqual(self.rebuild("g1", first, context=BatchContext(
            catalog=catalog((1, 2)), mappings=mappings((1, 2)),
            window_start=hour(0), window_end=hour(48)))["attempts"], 1)
        self.assertEqual(list(self.mongo.db.batch_hourly_views.find().sort("_id", 1)), before)

        offset = 1 + max(r["offset"] for r in rows if r["topic"] == "air_quality_raw")
        later = rows + [record("air_quality_raw", offset, pm25(1, "a", 6, -1, collected=20)),
                        record("air_quality_raw", offset + 1, pm25(1, "b", 6, None, collected=20))]
        self.rebuild("g2", write_archive(self.root, later, manifest_id="m2"))
        generation, values = self.history()
        self.assertEqual((generation, values[hour(6)]), ("g2", None))
        with self.assertRaises(RuntimeError):  # g1 would revive the retracted hour
            from database.products import rollback_generation
            rollback_generation(self.mongo.db, "g1", expected="g2")
        summary = self.resolver().quality_summary(scope="live", run_id=None)
        self.assertGreater(summary["domains"]["pm25"]["quarantined"], 0)
        latest = self.resolver().latest(scope="live", run_id=None, station_id="openaq:1")
        self.assertEqual(latest["latest_usable"]["value_ug_m3"], 5.0)
        wx = self.resolver().weather(scope="live", run_id=None, location_id="grid:1",
                                     start=hour(0), end=hour(9), limit=5)
        self.assertEqual(len(wx["rows"]), 5)

    def test_interrupted_publication_keeps_the_previous_generation_then_retries(self):
        cutoff = write_archive(self.root, rich_live())
        self.rebuild("g1", cutoff)
        for target in ("streaming.quality_batch.write_parquet", "streaming.quality_batch._write_rows",
                       "database.products.validate_generation"):
            with mock.patch(target, side_effect=OSError("disk full")), self.assertRaises(OSError):
                self.rebuild("g2", cutoff)
            self.assertEqual(self.history()[0], "g1")
            self.assertEqual(self.mongo.db.batch_generations.find_one({"_id": "g2"})["status"], "failed")
        self.rebuild("g2", cutoff)
        self.assertEqual(self.history()[0], "g2")

    def test_losing_build_does_not_replace_the_winner(self):
        from database.products import PublicationLost, validate_generation

        cutoff = write_archive(self.root, rich_live())

        def slow(db, state, *rest):
            if state["_id"] == "slow":
                self.rebuild("fast", cutoff)
            return validate_generation(db, state, *rest)

        with mock.patch("database.products.validate_generation", slow):
            with self.assertRaises(PublicationLost):
                self.rebuild("slow", cutoff)
        self.assertEqual(self.history()[0], "fast")

    def test_rule_comparison_and_quarantine_reprocessing(self):
        from streaming.batch_admin import compare_generations

        cutoff = write_archive(self.root, rich_live())
        base = self.rebuild("v1", cutoff, rule_version="rules-v1")
        candidate = self.rebuild("v2", cutoff, rule_version="rules-v2", activate=False)
        paths = [output_directory(f"{self.root}/batch", g["manifest"], g["_id"])
                 for g in (base, candidate)]
        report = compare_generations(spark, *paths, output_path=f"{self.root}/report")
        self.assertEqual(set(report["station_hours"]), {"unchanged"})
        self.assertEqual(report["redecided"], {
            "not_processed->accepted": 15, "not_processed->quarantined": 1,
            "quarantined->quarantined": 3, "not_processed->not_processed": 1})
        self.assertEqual(self.history()[0], "v1")  # comparing promoted nothing
        # Dates are read back through partition pruning.
        day = compare_generations(spark, *paths, start_date="2026-01-02", end_date="2026-01-02")
        self.assertLess(day["station_hours"]["unchanged"], report["station_hours"]["unchanged"])

    def test_command_line_and_scope_isolation(self):
        rows = wrapped("run", [("d", "air_quality_raw", pm25(1, "a", 0, 4.0))])
        path = Path(self.root) / "cutoff.json"
        path.write_text(json.dumps(write_archive(self.root, rows)))
        arguments = ["--archive-root", self.root, "--cutoff-file", str(path), "--output-path",
                     f"{self.root}/batch", "--generation", "g1", "--rule-version", "rules-v2",
                     "--mongo-uri", MONGO]
        for database in ("urban_air_quality", "urban_air_quality_collector"):
            with self.assertRaises(ValueError):
                main([*arguments, "--database", database])
        with self.assertRaises(ValueError):
            main([*arguments, "--database", self.name], dataset="live")
        with mock.patch("streaming.quality_batch.spark_session",
                        return_value=mock.Mock(wraps=spark, stop=lambda: None,
                                               conf=spark.conf, sparkContext=spark.sparkContext,
                                               read=spark.read)):
            self.assertEqual(main([*arguments, "--database", self.name]), 0)
        result = self.resolver().latest(scope="experiment", run_id="run", station_id="openaq:1")
        self.assertEqual(result["latest_usable"]["value_ug_m3"], 4.0)


if __name__ == "__main__":
    unittest.main()
