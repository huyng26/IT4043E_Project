"""Spark tests for P4.6 diagnostic coursework demonstrations.

Requires PySpark, pandas, pyarrow, numpy, and Java 17. Skips cleanly when any
optional dependency or Java is unavailable so the stdlib-only CI job passes.
Uses one shared local[2] SparkSession (1g driver memory) and temp directories.
"""

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path

try:
    import numpy  # noqa: F401
    import pandas  # noqa: F401
    import pyarrow  # noqa: F401
    import pyspark  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest(
        "pyspark/pandas/pyarrow/numpy is not installed (pip install '.[streaming]')"
    ) from error

if shutil.which("java") is None or subprocess.run(["java", "-version"], capture_output=True).returncode:
    raise unittest.SkipTest("Java is not available")

from streaming.demos.advanced_agg import (
    cube_station_day_domain,
    rolling_24h_mean_std,
    rollup_station_day_domain,
    run_advanced_agg_demo,
    station_percentiles,
)
from streaming.demos.common import DIAGNOSTIC_ISOLATION_NOTE
from streaming.demos.custom_agg import (
    MEMORY_BOUND_NOTE,
    coverage_weighted_pm25,
    daily_coverage_weighted_pm25,
    rolling_window_coverage_weighted_pm25,
    run_custom_agg_demo,
)
from streaming.demos.output_modes import run_output_modes_demo
from streaming.demos.stateful import run_stateful_demo
from streaming.demos.udfs import (
    classify_pm25_record,
    classify_with_native_expr,
    classify_with_pandas_udf,
    run_udfs_demo,
)
from streaming.demos.watermark import run_watermark_demo

spark = None


def setUpModule():
    global spark
    from pyspark.sql import SparkSession

    try:
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("spark-demos-tests")
            .config("spark.driver.memory", "1g")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.execution.arrow.pyspark.enabled", "true")
            .getOrCreate()
        )
    except Exception as error:
        raise unittest.SkipTest(f"Spark does not start: {error}") from error
    spark.sparkContext.setLogLevel("ERROR")


def tearDownModule():
    if spark is not None:
        spark.stop()


def _write_jsonl(path: Path, records: list[dict], *, mtime: float | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(json.dumps(r) for r in records) + "\n",
        encoding="utf-8",
    )
    if mtime is not None:
        os.utime(path, (mtime, mtime))


def _event(
    delivery_id: str,
    station_id: str,
    event_time: str,
    value: float | None,
    *,
    topic: str = "air_quality_raw",
    domain: str = "pm25",
    disposition: str = "accepted",
    usable: bool = True,
    flags: list[str] | None = None,
) -> dict:
    return {
        "delivery_id": delivery_id,
        "topic": topic,
        "domain": domain,
        "disposition": disposition,
        "usable": usable,
        "station_id": station_id,
        "sensor_id": "s1",
        "event_time": event_time,
        "value": value,
        "quality_flags": [] if flags is None else flags,
    }


class SparkDemosTestCase(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="spark-demos-"))
        self.addCleanup(shutil.rmtree, self.root, True)


class OutputModesDemoTests(SparkDemosTestCase):
    def test_output_modes_append_update_complete(self):
        src = self.root / "events"
        out = self.root / "diagnostics"
        _write_jsonl(
            src / "00_batch.json",
            [
                _event("d1", "openaq:1", "2026-01-02T10:00:00Z", 10.0),
                _event("d2", "openaq:1", "2026-01-02T11:00:00Z", 20.0),
                _event("d3", "openaq:2", "2026-01-02T10:00:00Z", 30.0),
                _event(
                    "d4",
                    "openaq:2",
                    "2026-01-02T11:00:00Z",
                    None,
                    disposition="quarantined",
                    usable=False,
                    flags=["invalid_json"],
                ),
                _event(
                    "d5",
                    "grid:1",
                    "2026-01-02T10:00:00Z",
                    21.5,
                    topic="weather_raw",
                    domain="weather",
                ),
            ],
        )
        res = run_output_modes_demo(
            spark,
            source=str(src),
            source_format="json",
            output_root=str(out),
            run_id="test-run",
            mode="all",
            available_now=True,
        )
        run_dir = Path(res["run_dir"])
        for fname in ("plan.txt", "progress.json", "result-sample.json", "timings.json", "README.md"):
            self.assertTrue((run_dir / fname).is_file(), fname)

        self.assertEqual(res["modes"]["append"]["output_row_count"], 5)

        by_station = {
            row["station_id"]: row for row in res["modes"]["update"]["latest_by_station"]
        }
        self.assertEqual(by_station["openaq:1"]["record_count"], 2)
        self.assertAlmostEqual(by_station["openaq:1"]["mean_pm25"], 15.0, places=6)
        self.assertEqual(by_station["openaq:2"]["record_count"], 2)
        self.assertEqual(by_station["openaq:2"]["usable_count"], 1)

        complete_map = {
            (r["topic"], r["domain"], r["disposition"]): (r["record_count"], r["usable_count"])
            for r in res["modes"]["complete"]["totals"]
        }
        self.assertEqual(complete_map[("air_quality_raw", "pm25", "accepted")], (3, 3))
        self.assertEqual(complete_map[("air_quality_raw", "pm25", "quarantined")], (1, 0))
        self.assertEqual(complete_map[("weather_raw", "weather", "accepted")], (1, 1))


class WatermarkDemoTests(SparkDemosTestCase):
    def test_watermark_on_time_late_within_late_beyond_and_dedup(self):
        src = self.root / "wm_events"
        out = self.root / "diagnostics"
        base_mtime = 1700000000.0

        # Batch 0: on-time event + exact duplicate delivery_id -> watermark becomes 08:15
        _write_jsonl(
            src / "00_ontime.json",
            [
                _event("d1", "openaq:1", "2026-01-02T10:15:00Z", 20.0),
                _event("d1", "openaq:1", "2026-01-02T10:15:00Z", 20.0),
            ],
            mtime=base_mtime,
        )
        # Since Spark 3.4 a batch drops late rows against the watermark of the batch
        # before it, so batch 1 still filters with the initial watermark (0) and the
        # late-beyond event has to arrive in batch 2, once 08:15 is the late-row bound.
        # Batch 1 (watermark 08:15, late-row bound 0): late-within (09:30, KEPT), dup d1 (DROPPED)
        _write_jsonl(
            src / "01_late.json",
            [
                _event("d2", "openaq:1", "2026-01-02T09:30:00Z", 15.0),
                _event("d1", "openaq:1", "2026-01-02T10:15:00Z", 20.0),
            ],
            mtime=base_mtime + 10,
        )
        # Batch 2 (late-row bound 08:15): late-beyond (07:30, DROPPED); 14:30 advances the
        # event clock -> end-of-batch watermark becomes 12:30
        _write_jsonl(
            src / "02_advance.json",
            [
                _event("d3", "openaq:1", "2026-01-02T07:30:00Z", 999.0),
                _event("d4", "openaq:1", "2026-01-02T14:30:00Z", 30.0),
            ],
            mtime=base_mtime + 20,
        )
        # Batch 3 (wm=12:30): triggers append emission of finalized [09:00,10:00) and [10:00,11:00)
        _write_jsonl(
            src / "03_flush.json",
            [_event("d5", "openaq:1", "2026-01-02T15:30:00Z", 40.0)],
            mtime=base_mtime + 30,
        )

        res = run_watermark_demo(
            spark,
            source=str(src),
            source_format="json",
            output_root=str(out),
            run_id="wm-test",
            watermark_delay="2 hours",
            window_duration="1 hour",
            available_now=True,
            max_files_per_trigger=1,
        )

        windows = {
            (r["station_id"], str(r["window_start"])[:16]): r
            for r in res["emitted_windows"]
        }
        # Late-within [09:00, 10:00) reached the window
        self.assertIn(("openaq:1", "2026-01-02T09:00"), windows)
        self.assertEqual(windows[("openaq:1", "2026-01-02T09:00")]["record_count"], 1)
        self.assertAlmostEqual(windows[("openaq:1", "2026-01-02T09:00")]["mean_pm25"], 15.0)

        # On-time [10:00, 11:00) deduplicated d1 to 1 record
        self.assertIn(("openaq:1", "2026-01-02T10:00"), windows)
        self.assertEqual(windows[("openaq:1", "2026-01-02T10:00")]["record_count"], 1)
        self.assertAlmostEqual(windows[("openaq:1", "2026-01-02T10:00")]["mean_pm25"], 20.0)

        # Late-beyond [07:00, 08:00) was dropped by watermark
        self.assertNotIn(("openaq:1", "2026-01-02T07:00"), windows)
        self.assertGreaterEqual(res["state_metrics"]["numRowsDroppedByWatermark"], 1)

        readme = (Path(res["run_dir"]) / "README.md").read_text(encoding="utf-8")
        self.assertIn(DIAGNOSTIC_ISOLATION_NOTE, readme)


class StatefulDemoTests(SparkDemosTestCase):
    def test_stateful_flatline_spike_and_checkpoint_restart(self):
        src = self.root / "stateful_events"
        out = self.root / "diagnostics"
        ckpt = self.root / "checkpoints" / "diagnostics" / "stateful" / "restart-test"
        base_mtime = 1700000100.0

        # Run 1: two identical readings for openaq:1 (flatline=2) and baseline for openaq:2
        _write_jsonl(
            src / "00_part1.json",
            [
                _event("s1", "openaq:1", "2026-01-02T01:00:00Z", 25.0),
                _event("s2", "openaq:1", "2026-01-02T02:00:00Z", 25.0),
                _event("s3", "openaq:2", "2026-01-02T01:00:00Z", 10.0),
            ],
            mtime=base_mtime,
        )
        run1 = run_stateful_demo(
            spark,
            source=str(src),
            source_format="json",
            output_root=str(out),
            run_id="run-1",
            checkpoint_dir=str(ckpt),
            timeout_mode="processing",
            timeout_seconds=3600,
            spike_delta=50.0,
            available_now=True,
        )
        self.assertEqual(run1["latest_states"]["openaq:1"]["flatline_count"], 2)
        self.assertEqual(run1["latest_states"]["openaq:1"]["reading_count"], 2)
        self.assertFalse(run1["latest_states"]["openaq:1"]["spike_flag"])
        self.assertGreaterEqual(run1["state_metrics"]["numRowsTotal"], 2)
        self.assertGreater(run1["state_metrics"]["stateMemory"], 0)
        self.assertEqual(
            run1["state_metrics"]["stateMemory"], run1["state_metrics"]["memoryUsedBytes"]
        )

        # Run 2: add new input file and restart from the SAME checkpoint
        _write_jsonl(
            src / "01_part2.json",
            [
                _event("s4", "openaq:1", "2026-01-02T03:00:00Z", 25.0),
                _event("s5", "openaq:1", "2026-01-02T04:00:00Z", 25.0),
                _event("s6", "openaq:2", "2026-01-02T02:00:00Z", 180.0),
            ],
            mtime=base_mtime + 10,
        )
        run2 = run_stateful_demo(
            spark,
            source=str(src),
            source_format="json",
            output_root=str(out),
            run_id="run-2",
            checkpoint_dir=str(ckpt),
            timeout_mode="processing",
            timeout_seconds=3600,
            spike_delta=50.0,
            available_now=True,
        )
        # Checkpoint preserved state: flatline_count continued 2 -> 4 (not reset to 2)
        self.assertEqual(run2["latest_states"]["openaq:1"]["flatline_count"], 4)
        self.assertEqual(run2["latest_states"]["openaq:1"]["reading_count"], 4)
        self.assertFalse(run2["latest_states"]["openaq:1"]["spike_flag"])

        # Spike detected against restored EWMA for openaq:2
        self.assertEqual(run2["latest_states"]["openaq:2"]["reading_count"], 2)
        self.assertEqual(run2["latest_states"]["openaq:2"]["flatline_count"], 1)
        self.assertTrue(run2["latest_states"]["openaq:2"]["spike_flag"])
        self.assertAlmostEqual(run2["latest_states"]["openaq:2"]["last_value"], 180.0)


class UdfsDemoTests(SparkDemosTestCase):
    def test_udfs_parity_with_native_and_python_plus_plans(self):
        from pyspark.sql import types as T

        schema = T.StructType(
            [
                T.StructField("row_id", T.IntegerType(), False),
                T.StructField("disposition", T.StringType(), True),
                T.StructField("value_ug_m3", T.DoubleType(), True),
                T.StructField("quality_flags", T.ArrayType(T.StringType()), True),
            ]
        )
        fixture = [
            (1, "accepted", 0.0, []),
            (2, "accepted", 12.0, []),
            (3, "accepted", 12.5, []),
            (4, "accepted", 35.4, None),
            (5, "accepted", 45.0, []),
            (6, "accepted", 100.0, []),
            (7, "accepted", 200.0, []),
            (8, "accepted", 300.0, []),
            (9, "accepted", -1.0, []),
            (10, "accepted", None, []),
            (11, "accepted", float("nan"), []),
            (12, "accepted", float("inf"), []),
            (13, "accepted", 15.0, ["source_flagged"]),
            (14, "quarantined", 15.0, []),
            (15, None, 15.0, []),
        ]
        df = spark.createDataFrame(fixture, schema)
        udf_rows = {
            r["row_id"]: (r["pm25_band"], r["is_usable"])
            for r in classify_with_pandas_udf(df).collect()
        }
        native_rows = {
            r["row_id"]: (r["pm25_band"], r["is_usable"])
            for r in classify_with_native_expr(df).collect()
        }
        for row_id, disp, val, flags in fixture:
            expected = classify_pm25_record(disp, val, flags)
            self.assertEqual(udf_rows[row_id], expected, f"pandas_udf row {row_id}")
            self.assertEqual(native_rows[row_id], expected, f"native row {row_id}")

        out = self.root / "diagnostics"
        res = run_udfs_demo(
            spark,
            source="synthetic:120",
            output_root=str(out),
            run_id="udf-test",
            repeats=2,
        )
        self.assertTrue(res["timings"]["parity_match"])
        self.assertIn("ArrowEvalPython", res["udf_plan"])
        self.assertNotIn("ArrowEvalPython", res["native_plan"])
        self.assertNotIn("BatchEvalPython", res["native_plan"])
        for fname in ("plan.txt", "result-sample.json", "timings.json", "README.md"):
            self.assertTrue((Path(res["run_dir"]) / fname).is_file(), fname)


class CustomAggDemoTests(SparkDemosTestCase):
    def test_custom_agg_groupby_and_window_parity(self):
        from pyspark.sql import types as T

        schema = T.StructType(
            [
                T.StructField("station_id", T.StringType(), False),
                T.StructField("hour_start", T.StringType(), False),
                T.StructField("day", T.StringType(), False),
                T.StructField("domain", T.StringType(), False),
                T.StructField("value_ug_m3", T.DoubleType(), True),
                T.StructField("coverage", T.DoubleType(), True),
            ]
        )
        base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)

        def h(offset: int) -> tuple[str, str]:
            dt = base + timedelta(hours=offset)
            text = dt.isoformat(timespec="microseconds")
            return text, text[:10]

        raw = [
            # openaq:1 day 1: weighted mean = (10*0.25 + 50*1.0) / 1.25 = 42.0
            ("openaq:1", *h(0), "pm25", 10.0, 0.25),
            ("openaq:1", *h(1), "pm25", 50.0, 1.0),
            ("openaq:1", *h(2), "pm25", None, 1.0),
            # openaq:1 day 3 (gap > 24h from day 1): rolling 24h must only include hour 48
            ("openaq:1", *h(48), "pm25", 80.0, 0.5),
            # openaq:2 day 1: all zero/null coverage -> NULL
            ("openaq:2", *h(0), "pm25", 20.0, 0.0),
            ("openaq:2", *h(1), "pm25", 30.0, None),
        ]
        df = spark.createDataFrame(raw, schema)

        daily = {
            (r["station_id"], r["day"]): r["cw_pm25_day"]
            for r in daily_coverage_weighted_pm25(df).collect()
        }
        self.assertAlmostEqual(
            daily[("openaq:1", "2026-01-01")],
            coverage_weighted_pm25([10.0, 50.0, None], [0.25, 1.0, 1.0]),
            places=6,
        )
        self.assertAlmostEqual(daily[("openaq:1", "2026-01-03")], 80.0, places=6)
        self.assertIsNone(daily[("openaq:2", "2026-01-01")])

        windowed = {
            (r["station_id"], r["hour_start"]): r["cw_pm25_rolling_24h"]
            for r in rolling_window_coverage_weighted_pm25(df).collect()
        }
        self.assertAlmostEqual(windowed[("openaq:1", h(0)[0])], 10.0, places=6)
        self.assertAlmostEqual(windowed[("openaq:1", h(1)[0])], 42.0, places=6)
        # Hour 48 is >24h after hour 1, so rangeBetween(-23h, 0) sees only hour 48
        self.assertAlmostEqual(windowed[("openaq:1", h(48)[0])], 80.0, places=6)
        self.assertIsNone(windowed[("openaq:2", h(0)[0])])

        out = self.root / "diagnostics"
        res = run_custom_agg_demo(
            spark,
            source="synthetic:96",
            output_root=str(out),
            run_id="cw-test",
        )
        self.assertIn("AggregateInPandas", res["daily_plan"])
        self.assertIn("WindowInPandas", res["window_plan"])
        readme = (Path(res["run_dir"]) / "README.md").read_text(encoding="utf-8")
        self.assertIn(MEMORY_BOUND_NOTE, readme)


class AdvancedAggDemoTests(SparkDemosTestCase):
    def test_advanced_agg_percentiles_rollup_cube_rolling(self):
        from pyspark.sql import types as T

        schema = T.StructType(
            [
                T.StructField("station_id", T.StringType(), False),
                T.StructField("hour_start", T.StringType(), False),
                T.StructField("day", T.StringType(), False),
                T.StructField("domain", T.StringType(), False),
                T.StructField("disposition", T.StringType(), False),
                T.StructField("value_ug_m3", T.DoubleType(), True),
                T.StructField("coverage", T.DoubleType(), True),
                T.StructField("usable", T.BooleanType(), False),
                T.StructField("quality_flags", T.ArrayType(T.StringType()), True),
            ]
        )
        base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)

        def row(station: str, offset: int, val: float, domain: str = "pm25") -> tuple:
            dt = base + timedelta(hours=offset)
            ts = dt.isoformat(timespec="microseconds")
            return (station, ts, ts[:10], domain, "accepted", val, 1.0, True, [])

        data = [
            row("openaq:1", 0, 10.0),
            row("openaq:1", 1, 20.0),
            row("openaq:1", 2, 30.0),
            row("openaq:1", 30, 100.0),  # gap > 24h from hours 0..2
            row("openaq:2", 0, 5.0),
            row("openaq:2", 1, 15.0),
            row("openaq:1", 0, 22.0, domain="weather"),
        ]
        df = spark.createDataFrame(data, schema)

        pct = {r["station_id"]: r for r in station_percentiles(df).collect()}
        self.assertEqual(pct["openaq:1"]["usable_hours"], 4)
        self.assertLessEqual(pct["openaq:1"]["p50_pm25"], pct["openaq:1"]["p90_pm25"])
        self.assertLessEqual(pct["openaq:1"]["p90_pm25"], pct["openaq:1"]["p99_pm25"])

        rollup_rows = rollup_station_day_domain(df).collect()
        cube_rows = cube_station_day_domain(df).collect()
        grand_totals = [r for r in rollup_rows if r["grouping_id"] == 7]
        self.assertEqual(len(grand_totals), 1)
        self.assertEqual(grand_totals[0]["row_count"], len(data))
        self.assertGreater(len(cube_rows), len(rollup_rows))
        # Cube includes cross-station daily subtotal (domain=NULL, station=NULL, day=present -> grouping_id=6)
        self.assertTrue(any(r["grouping_id"] == 6 and r["day"] == "2026-01-01" for r in cube_rows))

        rolling = {
            (r["station_id"], r["hour_start"]): r for r in rolling_24h_mean_std(df).collect()
        }
        h2_ts = (base + timedelta(hours=2)).isoformat(timespec="microseconds")
        h30_ts = (base + timedelta(hours=30)).isoformat(timespec="microseconds")
        self.assertAlmostEqual(rolling[("openaq:1", h2_ts)]["rolling_24h_mean"], 20.0, places=6)
        self.assertAlmostEqual(rolling[("openaq:1", h2_ts)]["rolling_24h_std"], 10.0, places=6)
        self.assertEqual(rolling[("openaq:1", h2_ts)]["rolling_24h_hours"], 3)
        # Hour 30 is >24h after hour 2, so window contains only hour 30 (std_samp is NULL, pop_std is 0.0)
        self.assertEqual(rolling[("openaq:1", h30_ts)]["rolling_24h_hours"], 1)
        self.assertAlmostEqual(rolling[("openaq:1", h30_ts)]["rolling_24h_mean"], 100.0, places=6)
        self.assertIsNone(rolling[("openaq:1", h30_ts)]["rolling_24h_std"])
        self.assertAlmostEqual(rolling[("openaq:1", h30_ts)]["rolling_24h_pop_std"], 0.0, places=6)

        parquet_src = self.root / "product_parquet"
        df.write.parquet(str(parquet_src))
        out = self.root / "diagnostics"
        res = run_advanced_agg_demo(
            spark,
            source=str(parquet_src),
            output_root=str(out),
            run_id="adv-test",
        )
        self.assertTrue(res["timings"]["has_expand_in_rollup_plan"])
        self.assertTrue(res["timings"]["has_expand_in_cube_plan"])
        self.assertTrue(res["timings"]["has_window_in_rolling_plan"])
        readme = (Path(res["run_dir"]) / "README.md").read_text(encoding="utf-8")
        self.assertIn("streaming/spark_products.py", readme)


if __name__ == "__main__":
    unittest.main()
