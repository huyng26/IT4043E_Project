"""Pure-Python unit tests for P4.6 Spark demos (no PySpark/pandas/PyYAML required).

Covers formula references, stateful transition logic, source resolution,
state-operator progress extraction, and CLI argument parsing.
"""

import math
import unittest

from streaming.demos.__main__ import parser as demos_parser
from streaming.demos.common import (
    DEMO_NAMES,
    default_checkpoint_root,
    extract_state_operator_metrics,
    join_uri,
    resolve_source,
    synthetic_product_rows,
    validate_safe_name,
)
from streaming.demos.custom_agg import coverage_weighted_pm25
from streaming.demos.stateful import StationState, update_station_state
from streaming.demos.udfs import classify_pm25_record


class SourceAndPathTests(unittest.TestCase):
    def test_resolve_source_auto_and_explicit_prefixes(self):
        self.assertEqual(resolve_source("air_quality_raw,weather_raw"), ("kafka", "air_quality_raw,weather_raw"))
        self.assertEqual(resolve_source("kafka:quality_replay_noisy"), ("kafka", "quality_replay_noisy"))
        self.assertEqual(resolve_source("json:/tmp/events"), ("json", "/tmp/events"))
        self.assertEqual(resolve_source("parquet:/tmp/data"), ("parquet", "/tmp/data"))
        self.assertEqual(resolve_source("synthetic:500"), ("synthetic", "500"))
        self.assertEqual(resolve_source("synthetic"), ("synthetic", "200"))
        self.assertEqual(
            resolve_source("hdfs://hdfs-namenode:8020/urban-air/batch/pm25_hourly"),
            ("parquet", "hdfs://hdfs-namenode:8020/urban-air/batch/pm25_hourly"),
        )
        self.assertEqual(resolve_source("/tmp/sample.jsonl"), ("json", "/tmp/sample.jsonl"))

    def test_resolve_source_rejects_conflicts_and_empty(self):
        with self.assertRaises(ValueError):
            resolve_source("")
        with self.assertRaises(ValueError):
            resolve_source("kafka:")
        with self.assertRaises(ValueError):
            resolve_source("kafka:air_quality_raw", source_format="parquet")

    def test_default_checkpoint_root_and_uri_joining(self):
        self.assertEqual(
            default_checkpoint_root("hdfs://hdfs-namenode:8020/urban-air/diagnostics"),
            "hdfs://hdfs-namenode:8020/urban-air/checkpoints/diagnostics",
        )
        self.assertEqual(
            default_checkpoint_root("/tmp/out/diagnostics/"),
            "/tmp/out/checkpoints/diagnostics",
        )
        self.assertEqual(
            default_checkpoint_root("/tmp/custom-out"),
            "/tmp/custom-out/checkpoints/diagnostics",
        )
        self.assertEqual(
            join_uri("hdfs://nn:8020/urban-air/", "/diagnostics/", "watermark", "r1"),
            "hdfs://nn:8020/urban-air/diagnostics/watermark/r1",
        )

    def test_validate_safe_name(self):
        self.assertEqual(validate_safe_name("20260101T000000Z"), "20260101T000000Z")
        with self.assertRaises(ValueError):
            validate_safe_name("../escape")
        with self.assertRaises(ValueError):
            validate_safe_name("a/b")


class ClassificationFormulaTests(unittest.TestCase):
    def test_all_pm25_bands_and_boundaries(self):
        cases = [
            ("accepted", 0.0, [], ("good", True)),
            ("accepted", 12.0, [], ("good", True)),
            ("accepted", 12.01, [], ("moderate", True)),
            ("accepted", 35.4, [], ("moderate", True)),
            ("accepted", 35.41, [], ("unhealthy_sensitive", True)),
            ("accepted", 55.4, [], ("unhealthy_sensitive", True)),
            ("accepted", 55.5, [], ("unhealthy", True)),
            ("accepted", 150.4, [], ("unhealthy", True)),
            ("accepted", 150.5, [], ("very_unhealthy", True)),
            ("accepted", 250.4, [], ("very_unhealthy", True)),
            ("accepted", 250.5, [], ("hazardous", True)),
            ("accepted", 500.0, None, ("hazardous", True)),
        ]
        for disp, val, flags, expected in cases:
            with self.subTest(disp=disp, val=val, flags=flags):
                self.assertEqual(classify_pm25_record(disp, val, flags), expected)

    def test_unusable_and_quarantined_cases(self):
        self.assertEqual(classify_pm25_record("quarantined", 10.0, []), ("quarantined", False))
        self.assertEqual(classify_pm25_record(None, 10.0, []), ("quarantined", False))
        self.assertEqual(classify_pm25_record("accepted", None, []), ("unusable", False))
        self.assertEqual(classify_pm25_record("accepted", -0.1, []), ("unusable", False))
        self.assertEqual(classify_pm25_record("accepted", float("nan"), []), ("unusable", False))
        self.assertEqual(classify_pm25_record("accepted", float("inf"), []), ("unusable", False))
        self.assertEqual(
            classify_pm25_record("accepted", 15.0, ["source_flagged"]),
            ("unusable", False),
        )


class CoverageWeightedFormulaTests(unittest.TestCase):
    def test_weighted_mean_and_edge_cases(self):
        # Equal weights match simple mean
        self.assertAlmostEqual(
            coverage_weighted_pm25([10.0, 20.0, 30.0], [1.0, 1.0, 1.0]),
            20.0,
            places=9,
        )
        # Skewed weights: (10*0.25 + 50*1.0) / (0.25 + 1.0) = 52.5 / 1.25 = 42.0
        self.assertAlmostEqual(
            coverage_weighted_pm25([10.0, 50.0], [0.25, 1.0]),
            42.0,
            places=9,
        )
        # Nulls, NaNs, and zero coverage are excluded rather than treated as zero
        self.assertAlmostEqual(
            coverage_weighted_pm25(
                [10.0, None, 999.0, float("nan"), 30.0],
                [0.5, 1.0, 0.0, 1.0, 1.5],
            ),
            (10.0 * 0.5 + 30.0 * 1.5) / 2.0,
            places=9,
        )
        # All unusable/zero coverage returns None (SQL NULL)
        self.assertIsNone(coverage_weighted_pm25([], []))
        self.assertIsNone(coverage_weighted_pm25([None, 15.0], [1.0, 0.0]))
        self.assertIsNone(coverage_weighted_pm25([15.0], [None]))

    def test_mismatched_lengths_raises(self):
        with self.assertRaises(ValueError):
            coverage_weighted_pm25([1.0, 2.0], [1.0])


class StatefulTransitionTests(unittest.TestCase):
    def test_flatline_counting_spike_detection_and_ordering(self):
        # Out-of-order timestamps inside one micro-batch sort chronologically first
        s1 = update_station_state(
            None,
            [(3000, 20.0), (1000, 20.0), (2000, 20.0)],
            flatline_tolerance=0.0,
            spike_delta=50.0,
        )
        self.assertIsNotNone(s1)
        assert s1 is not None
        self.assertEqual(s1.flatline_count, 3)
        self.assertEqual(s1.reading_count, 3)
        self.assertEqual(s1.last_value, 20.0)
        self.assertEqual(s1.last_event_epoch_ms, 3000)
        self.assertFalse(s1.spike_flag)

        # Round-trip through plain Python tuple (as stored in Spark GroupState)
        restored = StationState.from_tuple(s1.as_tuple())
        self.assertEqual(restored, s1)
        for item, expected_type in zip(
            s1.as_tuple(), (float, int, int, int, float, bool)
        ):
            self.assertIs(type(item), expected_type)

        # Continue flatline across restart, then inject a spike
        s2 = update_station_state(restored, [(4000, 20.0)], spike_delta=50.0)
        assert s2 is not None
        self.assertEqual(s2.flatline_count, 4)
        self.assertEqual(s2.reading_count, 4)
        self.assertFalse(s2.spike_flag)

        s3 = update_station_state(s2, [(5000, 120.0)], spike_delta=50.0)
        assert s3 is not None
        self.assertEqual(s3.flatline_count, 1)
        self.assertEqual(s3.reading_count, 5)
        self.assertTrue(s3.spike_flag)
        self.assertTrue(math.isfinite(s3.ewma_value))

    def test_non_finite_readings_are_ignored(self):
        self.assertIsNone(update_station_state(None, [(1000, float("nan"))]))


class ProgressExtractionAndCliTests(unittest.TestCase):
    def test_extract_state_operator_metrics(self):
        recent = [
            {
                "batchId": 0,
                "numInputRows": 3,
                "eventTime": {"watermark": "2026-01-02T08:15:00.000Z"},
                "stateOperators": [
                    {
                        "operatorName": "dedupeWithinWatermark",
                        "numRowsTotal": 2,
                        "numRowsUpdated": 2,
                        "numRowsRemoved": 0,
                        "numRowsDroppedByWatermark": 0,
                        "memoryUsedBytes": 1024,
                    },
                    {
                        "operatorName": "stateStoreSave",
                        "numRowsTotal": 1,
                        "numRowsUpdated": 1,
                        "numRowsRemoved": 0,
                        "numRowsDroppedByWatermark": 0,
                        "memoryUsedBytes": 2048,
                    },
                ],
            },
            {
                "batchId": 1,
                "numInputRows": 2,
                "eventTime": {"watermark": "2026-01-02T12:30:00.000Z"},
                "stateOperators": [
                    {
                        "operatorName": "dedupeWithinWatermark",
                        "numRowsTotal": 3,
                        "numRowsUpdated": 1,
                        "numRowsRemoved": 0,
                        "numRowsDroppedByWatermark": 2,
                        "memoryUsedBytes": 1536,
                    },
                    {
                        "operatorName": "stateStoreSave",
                        "numRowsTotal": 2,
                        "numRowsUpdated": 1,
                        "numRowsRemoved": 0,
                        "numRowsDroppedByWatermark": 1,
                        "memoryUsedBytes": 3072,
                    },
                ],
            },
        ]
        metrics = extract_state_operator_metrics(recent)
        self.assertEqual(metrics["microBatches"], 2)
        self.assertEqual(metrics["numRowsDroppedByWatermark"], 3)
        self.assertEqual(metrics["numRowsTotal"], 5)
        self.assertEqual(metrics["stateMemory"], 4608)
        self.assertEqual(metrics["memoryUsedBytes"], 4608)
        self.assertEqual(
            metrics["operators"]["dedupeWithinWatermark"]["numRowsDroppedByWatermark"], 2
        )

    def test_cli_parses_all_demo_names_and_flags(self):
        p = demos_parser()
        for name in DEMO_NAMES:
            args = p.parse_args(
                [
                    name,
                    "--source",
                    "air_quality_raw",
                    "--output-root",
                    "hdfs://hdfs-namenode:8020/urban-air/diagnostics",
                    "--max-seconds",
                    "60",
                ]
            )
            self.assertEqual(args.demo, name)
            self.assertEqual(args.max_seconds, 60)
            self.assertFalse(args.available_now)

        args_avail = p.parse_args(
            ["watermark", "--source", "/tmp/events", "--output-root", "/tmp/out", "--available-now"]
        )
        self.assertTrue(args_avail.available_now)
        self.assertIsNone(args_avail.max_seconds)

        # --available-now and --max-seconds are mutually exclusive
        with self.assertRaises(SystemExit):
            p.parse_args(
                [
                    "watermark",
                    "--source",
                    "/tmp/events",
                    "--output-root",
                    "/tmp/out",
                    "--available-now",
                    "--max-seconds",
                    "10",
                ]
            )

    def test_synthetic_product_rows_deterministic(self):
        rows_a = synthetic_product_rows(50)
        rows_b = synthetic_product_rows(50)
        self.assertEqual(rows_a, rows_b)
        self.assertEqual(len(rows_a), 50)
        self.assertTrue(any(r[4] == "quarantined" for r in rows_a))
        self.assertTrue(any(r[3] == "weather" for r in rows_a))


if __name__ == "__main__":
    unittest.main()
