"""Synthetic workload generator, performance experiments and report (P8.2).

The pure-Python classes need nothing but the standard library. The Spark classes need
pyspark and Java and use a 20k-record workload on ``local[2]``; they take about 2-3 minutes
and write only to temporary directories. Run them in the Spark image, for example::

    docker run --rm -v "$PWD":/src:ro -w /src -e PYTHONPATH=/src:/src/tests \
        urban-air-quality-spark-k8s:local python -m unittest tests.test_bench -v
"""

import contextlib
import io
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from bench import common as C
from bench import generate as G
from bench import report as Report
from bench import run as R

try:
    import pyspark  # noqa: F401

    HAVE_SPARK = shutil.which("java") is not None and subprocess.run(
        ["java", "-version"], capture_output=True
    ).returncode == 0
except ImportError:
    HAVE_SPARK = False

JOIN_PLAN = """== Physical Plan ==
* HashAggregate (17)
+- Exchange (16)
   +- * HashAggregate (15)
      +- * Project (14)
         +- * SortMergeJoin Inner (13)
            :- * Sort (6)
            :  +- Exchange (5)
            :     +- * Project (4)
            :        +- * ColumnarToRow (2)
            :           +- Scan parquet  (1)
            +- * Sort (12)
               +- Exchange (11)
                  +- Scan parquet  (7)


(1) Scan parquet
PartitionFilters: [isnotnull(date#1), (date#1 >= 2026-01-02)]
PushedFilters: [IsNotNull(station_id), EqualTo(station_id,openaq:3)]
ReadSchema: struct<station_id:string>
"""
ADAPTIVE_PLAN = """== Physical Plan ==
AdaptiveSparkPlan (15)
+- == Final Plan ==
   * HashAggregate (9)
   +- AQEShuffleRead (8)
      +- ShuffleQueryStage (7), Statistics(sizeInBytes=64.0 B, rowCount=2)
         +- Exchange (6)
            +- * HashAggregate (5)
+- == Initial Plan ==
   HashAggregate (14)
   +- Exchange (13)

(8) AQEShuffleRead
Arguments: coalesced
(15) AdaptiveSparkPlan
Arguments: isFinalPlan=true
"""


class PlanTests(unittest.TestCase):
    def test_parameters_are_validated_and_derived(self):
        p = G.plan_workload(records=100_000, stations=200)
        self.assertEqual((p["hours_needed"], p["days"], p["hour_stride"]), (167, 7, 1))
        self.assertEqual(p["end_date"], "2026-01-07")
        spread = G.plan_workload(records=100_000, stations=200, days=30)
        self.assertEqual(spread["hour_stride"], 4)  # 720 hours / 167 needed, same rows spread out
        with self.assertRaisesRegex(G.WorkloadError, "too few"):
            G.plan_workload(records=1_000_000, stations=200, days=3)
        with self.assertRaises(G.WorkloadError):
            G.plan_workload(records=10, stations=2, duplicate_rate=0.4, correction_rate=0.2)
        with self.assertRaises(G.WorkloadError):
            G.plan_workload(records=0, stations=2)

    def test_workload_names_cannot_escape_the_bench_directory(self):
        for bad in ("", "../x", "a/b", ".hidden", "a..b"):
            with self.assertRaises(G.WorkloadError, msg=bad):
                G.workload_directory("/root", bad)
        self.assertEqual(G.workload_directory("hdfs://nn:8020/urban-air", "1m"), "hdfs://nn:8020/urban-air/bench/1m")

    def test_paths_get_a_scheme_and_deletes_stay_inside_their_owner(self):
        self.assertTrue(C.url("/tmp/x").startswith("file:///"))
        self.assertEqual(C.url("file:/tmp/warehouse/"), "file:///tmp/warehouse")
        self.assertTrue(C.is_local("file:/tmp/warehouse"))
        self.assertEqual(C.url("hdfs://nn:8020/a/"), "hdfs://nn:8020/a")
        with self.assertRaises(ValueError):
            C.remove_tree(None, "/tmp/other", inside="/tmp/bench/x")

    def test_plan_parser_reads_the_executed_tree(self):
        below = C.subtree_operators(JOIN_PLAN, root="SortMergeJoin")
        self.assertEqual(below["Exchange"], 2)
        self.assertEqual(below["Sort"], 2)
        facts = C.plan_facts(JOIN_PLAN)
        self.assertEqual(facts["join_strategies"], ["SortMergeJoin"])
        self.assertEqual(facts["exchanges"], 3)
        self.assertEqual(facts["partition_filters"], ["isnotnull(date#1), (date#1 >= 2026-01-02)"])
        self.assertIn("EqualTo(station_id,openaq:3)", facts["pushed_filters"][0])

    def test_adaptive_plans_use_the_final_plan_only(self):
        facts = C.plan_facts(ADAPTIVE_PLAN)
        self.assertEqual(facts["exchanges"], 1)  # not 2: the initial plan is ignored
        self.assertTrue(facts["adaptive_final"] and facts["coalesced_shuffle_read"])
        self.assertFalse(facts["skew_join"])

    def test_report_renders_cases_assertions_and_caveats(self):
        case = {
            "case": "partitioned-pruned", "seconds_cold": 1.5, "seconds_warm_median": 0.5,
            "scan": {"files_read": 3, "bytes_read": 3 * 2**20}, "plan_facts": C.plan_facts(JOIN_PLAN),
            "stages_last_run": {"available": True, "inputBytes": 2**20, "shuffleReadBytes": 0,
                                "shuffleWriteBytes": 2**20, "memoryBytesSpilled": 0, "diskBytesSpilled": 0, "numTasks": 7},
        }
        result = {
            "experiment": "pruning", "workload": "1m", "records": 1_000_000, "dataset": "benchmark",
            "workload_hash": "ab" * 32, "reps": 3, "environment": {"commit": "c0ffee" * 6, "spark_version": "3.5.8",
                                                                  "executors": [{"id": "1", "host": "n1", "cores": 1}]},
            "cases": [case], "assertions": {"a": {"ok": True, "detail": ""}, "b": {"ok": False, "detail": "x"}},
            "findings": ["f"],
        }
        text = Report.render([result])
        self.assertIn("| `partitioned-pruned` | 1.50 | 0.50 | 3 | 3.00 |", text)
        self.assertIn("PartitionFilters(date)", text)
        self.assertIn("**FAIL** `b`", text)
        self.assertIn("synthetic", text)
        self.assertIn("No metrics.json", Report.render([]))
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "pruning").mkdir()
            (Path(tmp) / "pruning" / "metrics.json").write_text(json.dumps(result))
            self.assertEqual(len(Report.load(tmp)), 1)
            self.assertEqual(Report.main(["--output", tmp, "--markdown", str(Path(tmp) / "summary.md")]), 0)
            self.assertTrue((Path(tmp) / "summary.md").exists())


@unittest.skipUnless(HAVE_SPARK, "needs pyspark and Java")
class SparkBenchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="bench-test-")
        cls.root = f"{cls.tmp}/root"
        try:
            cls.spark = C.build_session(
                "bench-tests", master="local[2]", warehouse=f"{cls.tmp}/warehouse", local_tests=True,
                conf={"spark.sql.shuffle.partitions": "4"},
            )
        except Exception as error:
            shutil.rmtree(cls.tmp, ignore_errors=True)
            raise unittest.SkipTest(f"Spark does not start: {error}") from error
        cls.manifest = G.generate(cls.spark, root=cls.root, workload="t20k", records=20_000, stations=40)
        cls.output = f"{cls.tmp}/out"
        cls.bench = R.Bench(
            cls.spark, root=cls.root, workload="t20k", output=cls.output, reps=2,
            params={"buckets": 4, "shuffle_partitions": (4, 16), "aqe_shuffle_partitions": 50,
                    "skew_threshold_bytes": 1024, "skew_advisory_bytes": 2048, "cache_rounds": 2},
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def archive(self):
        return self.spark.read.parquet(f"{self.root}/bench/t20k/archive")

    # --- generator ------------------------------------------------------------

    def test_archive_has_the_interface_b_schema_plus_the_date_partition(self):
        frame = self.archive()
        self.assertEqual(
            [f.name for f in frame.schema.fields if f.name != "date"],
            ["dataset", "run_id", "topic", "topic_epoch", "partition", "offset", "key", "value",
             "headers", "kafka_timestamp", "captured_at", "value_sha256"],
        )
        self.assertEqual(frame.count(), 20_000)
        self.assertEqual({r[0] for r in frame.select("dataset").distinct().collect()}, {"benchmark"})
        self.assertEqual({r[0] for r in frame.select("run_id").distinct().collect()}, {"t20k"})
        self.assertEqual(len(list(Path(f"{self.root}/bench/t20k/archive").glob("date=*"))), 7)
        self.assertEqual(self.manifest["dataset"], "benchmark")
        self.assertEqual(self.manifest["tables"]["archive"]["rows"], 20_000)

    def test_duplicate_and_correction_rates_are_exact_and_ids_are_stable(self):
        from pyspark.sql import functions as F

        frame = self.archive()
        counts = self.manifest["counts"]
        identical = frame.count() - frame.select("value_sha256").distinct().count()
        events = frame.select(F.get_json_object(F.col("value").cast("string"), "$.event_id").alias("e")).distinct().count()
        self.assertEqual(identical, counts["duplicate_records"])  # byte-identical re-deliveries
        self.assertEqual(events, counts["distinct_events"])  # corrections keep the event ID
        self.assertEqual(counts["distinct_events"] + counts["duplicate_records"] + counts["correction_records"], 20_000)
        self.assertAlmostEqual(counts["observed_duplicate_rate"], 0.02, delta=0.008)
        self.assertAlmostEqual(counts["observed_correction_rate"], 0.01, delta=0.006)
        self.assertGreater(counts["weather_records"], 0)
        self.assertEqual(counts["pm25_records"] + counts["weather_records"], 20_000)

    def test_generation_is_deterministic_and_seed_sensitive(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = G.generate(self.spark, root=f"{tmp}/a", workload="d", records=3000, stations=10)
            again = G.generate(self.spark, root=f"{tmp}/b", workload="d", records=3000, stations=10)
            other = G.generate(self.spark, root=f"{tmp}/c", workload="d", records=3000, stations=10, seed=7)
        self.assertEqual(first["workload_hash"], again["workload_hash"])
        self.assertEqual(first["fingerprint"], again["fingerprint"])
        self.assertNotEqual(first["fingerprint"]["checksum"], other["fingerprint"]["checksum"])

    def test_existing_workloads_are_not_overwritten_silently(self):
        with self.assertRaisesRegex(G.WorkloadError, "overwrite"):
            G.generate(self.spark, root=self.root, workload="t20k", records=20_000, stations=40)

    def test_hourly_tables_agree_with_the_newest_archive_revisions(self):
        from pyspark.sql import functions as F

        clean = R.cleaned(self.bench).groupBy("station_id", "hour_start").agg(F.avg("value").alias("v"))
        hourly = self.spark.read.parquet(f"{self.root}/bench/t20k/hourly").where("usable")
        joined = hourly.join(clean, ["station_id", "hour_start"], "full_outer")
        self.assertEqual(joined.where(F.col("v").isNull() | F.col("value_ug_m3").isNull()).count(), 0)
        self.assertLess(joined.agg(F.max(F.abs(F.col("value_ug_m3") - F.col("v")))).first()[0], 1e-3)
        stations = self.spark.read.parquet(f"{self.root}/bench/t20k/stations")
        self.assertEqual(stations.count(), 40)
        self.assertEqual(stations.where("latitude is null or longitude is null").count(), 0)

    def test_generator_cli_reports_known_counts(self):
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out):
            code = G.main(["--root", tmp, "--workload", "cli", "--records", "2000", "--stations", "10"], spark=self.spark)
        self.assertEqual(code, 0)
        self.assertIn('"records": 2000', out.getvalue())

    # --- experiments ----------------------------------------------------------------

    def run_experiment(self, name):
        result = R.run_experiment(self.bench, name)
        failed = {k: v["detail"] for k, v in result["assertions"].items() if not v["ok"]}
        self.assertEqual(failed, {}, f"{name}: assertions that did not hold")
        folder = Path(self.output) / name
        self.assertTrue((folder / "metrics.json").exists())
        saved = json.loads((folder / "metrics.json").read_text())
        self.assertEqual(saved["dataset"], "benchmark")
        self.assertEqual(saved["workload_hash"], self.manifest["workload_hash"])
        for key in ("spark_version", "spark_conf", "executors", "commit", "workload"):
            self.assertIn(key, saved["environment"])
        for case in saved["cases"]:
            self.assertTrue((folder / case["plan_file"]).read_text().startswith("#"), case["case"])
            self.assertIn("seconds_cold", case)
        return saved

    def test_partition_pruning_and_dynamic_pruning(self):
        saved = self.run_experiment("pruning")
        by = {c["case"]: c for c in saved["cases"]}
        self.assertIn("PartitionFilters: [isnotnull(date", (Path(self.output) / "pruning" / "plan-partitioned-pruned.txt").read_text())
        self.assertLess(by["partitioned-pruned"]["scan"]["files_read"], by["unpartitioned-filter"]["scan"]["files_read"])
        self.assertTrue(by["dpp-on"]["plan_facts"]["dynamic_pruning"])
        self.assertFalse(by["dpp-off"]["plan_facts"]["dynamic_pruning"])

    def test_bucketed_join_has_no_exchange_below_the_join(self):
        saved = self.run_experiment("bucketing")
        by = {c["case"]: c for c in saved["cases"]}
        self.assertEqual(by["join-bucketed"]["below_join"].get("Exchange", 0), 0)
        self.assertEqual(by["join-plain"]["below_join"].get("Exchange"), 2)
        self.assertTrue(by["join-bucketed"]["plan_facts"]["bucketed_scan"])

    def test_cached_frames_are_registered_then_released(self):
        saved = self.run_experiment("caching")
        by = {c["case"]: c for c in saved["cases"]}
        self.assertEqual(by["none"]["storage_at_end"], [])
        self.assertTrue(by["memory-only"]["storage_at_end"])
        self.assertEqual(by["memory-only"]["storage_after_unpersist"], [])
        self.assertEqual(C.storage_info(self.spark), [])

    def test_plans_report_what_the_optimizer_executed(self):
        saved = self.run_experiment("plans")
        by = {c["case"]: c for c in saved["cases"]}
        self.assertTrue(by["aqe-on"]["plan_facts"]["coalesced_shuffle_read"])
        self.assertTrue(by["skew-aqe-on-skewjoin-on"]["plan_facts"]["skew_join"])
        self.assertEqual(by["broadcast-threshold--1"]["plan_facts"]["join_strategies"], ["SortMergeJoin"])
        self.assertEqual(by[f"broadcast-threshold-{10 << 20}"]["plan_facts"]["join_strategies"], ["BroadcastHashJoin"])

    def test_join_hints_are_checked_against_the_executed_strategy(self):
        saved = self.run_experiment("joins")
        executed = {c["case"]: c["executed"] for c in saved["cases"]}
        self.assertEqual(executed["fact-dim-broadcast"], ["BroadcastHashJoin"])
        self.assertEqual(executed["fact-dim-merge"], ["SortMergeJoin"])
        self.assertEqual(executed["fact-fact-shuffle_hash"], ["ShuffledHashJoin"])

    def test_shuffle_partition_sweep(self):
        saved = self.run_experiment("shuffle-partitions")
        self.assertEqual(len(saved["cases"]), 4)  # two settings, AQE off and on

    def test_cli_runs_one_experiment_and_writes_the_summary(self):
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out):
            code = R.main(["joins", "--root", self.root, "--workload", "t20k", "--output", tmp, "--reps", "2"], spark=self.spark)
            self.assertEqual(code, 0)
            self.assertTrue((Path(tmp) / "joins" / "metrics.json").exists())
            self.assertTrue((Path(tmp) / "summary.md").exists())
            self.assertEqual(len(Report.load(tmp)), 1)
        self.assertIn("# Benchmark report", out.getvalue())
        self.assertEqual(R.main(["joins", "--root", self.root, "--workload", "t20k", "--output", "/tmp/x", "--reps", "1"], spark=self.spark), 2)


if __name__ == "__main__":
    unittest.main()
