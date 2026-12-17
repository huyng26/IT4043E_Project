"""P7.1/P7.6: feature pipeline, joins, leakage and statistics on SYNTHETIC history.

Spark tests; skipped without PySpark. They only prove the pipeline's mechanics, never
forecast accuracy.
"""

import copy
import json
import math
import shutil
import statistics
import tempfile
import unittest
from datetime import timedelta

from ml_support import (  # noqa: I001
    START, catalog_document, epoch, mapping_document, synthetic_history, weather_row,
    write_products,
)

try:
    from pyspark.sql import SparkSession

    from ml import common, features
    from ml.quality_features import HISTORY_FEATURES
    from streaming.batch_input import BatchContext
except ImportError as error:
    raise unittest.SkipTest(f"the ml extra is not installed: {error}") from error

HOUR = 3600
spark = None


def setUpModule():
    global spark
    try:
        spark = (SparkSession.builder.master("local[2]").appName("ml-features-tests")
                 .config("spark.driver.memory", "1g").config("spark.sql.shuffle.partitions", "4")
                 .config("spark.ui.enabled", "false").getOrCreate())
    except Exception as error:  # noqa: BLE001
        raise unittest.SkipTest(f"Spark does not start: {error}") from error
    spark.sparkContext.setLogLevel("ERROR")
    features.configure(spark)


def tearDownModule():
    if spark is not None:
        spark.stop()


def origins(first_hour, last_hour):
    return features.OriginSpec(epoch(START) + first_hour * HOUR, epoch(START) + (last_hour + 1) * HOUR)


class FeatureCase(unittest.TestCase):
    """A fresh synthetic history per test; override ``self.pm25``/``self.weather`` to perturb."""

    stations = 3
    days = 8

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)
        self.pm25, self.weather, self.ids = synthetic_history(stations=self.stations, days=self.days)
        self.context = BatchContext(catalog=catalog_document(self.ids),
                                    mappings=mapping_document(self.ids))

    def built(self, spec, *, pm25=None, weather=None, targets=None, optimised=True, name="p"):
        directory = write_products(spark, f"{self.root}/{name}", pm25 or self.pm25,
                                   weather or self.weather)
        frames = features.read_products(spark, directory, spec)
        dims = features.dimensions(spark, self.context)
        reference = None
        if targets is not None:
            reference = features.read_products(spark, write_products(
                spark, f"{self.root}/{name}-targets", targets, self.weather), spec)[0]
        return features.build_features(frames[0], frames[1], dims, spec, targets=reference,
                                       optimised=optimised)

    @staticmethod
    def rows(frame):
        return {(r["station_id"], r["origin_epoch"], int(r.asDict().get("horizon", 0))): r.asDict()
                for r in frame.collect()}

    def series(self, station):
        return {epoch_of(r["hour_start"]): r["value_ug_m3"]
                for r in self.pm25 if r["station_id"] == station}


def epoch_of(text):
    return common.epoch_of(text)


class WindowFeatureTests(FeatureCase):
    def test_lags_and_rolling_statistics_match_a_hand_computation(self):
        spec = origins(100, 110)
        rows = self.rows(self.built(spec)[0])
        station = self.ids[1]
        values = self.series(station)
        checked = 0
        for (sid, origin, _), row in rows.items():
            if sid != station:
                continue
            at = lambda k: values.get(origin - k * HOUR)  # noqa: E731 - lag k = hour starting O-k
            for k in (1, 3, 6, 12, 24, 48):
                self.assertEqual(row[f"pm25_lag_{k}"], at(k), (origin, k))
            for w in (3, 6, 24):
                window = [at(k) for k in range(1, w + 1) if at(k) is not None]
                self.assertEqual(row[f"pm25_cov_{w}h"], len(window) / w)
                if window:
                    self.assertAlmostEqual(row[f"pm25_mean_{w}h"], statistics.fmean(window))
                if len(window) > 1:
                    self.assertAlmostEqual(row[f"pm25_std_{w}h"], statistics.stdev(window))
                else:
                    self.assertIsNone(row[f"pm25_std_{w}h"])
            self.assertEqual(row["pm25_last_missing"], 0.0 if at(1) is not None else 1.0)
            known = [k for k in range(1, 49) if at(k) is not None]
            age = None if not known else float(known[0] - 1)
            self.assertEqual(row["pm25_age_hours"], age if age is None or age < 48 else None)
            checked += 1
        self.assertEqual(checked, 11)

    def test_a_missing_hour_does_not_shift_a_lag(self):
        station = self.ids[0]
        gone = epoch(START) + 100 * HOUR
        self.pm25 = [r for r in self.pm25
                     if not (r["station_id"] == station and epoch_of(r["hour_start"]) == gone)]
        hourly = {(r["station_id"], r["origin_epoch"]): r
                  for r in self.built(origins(101, 103))[0].collect()}
        row = hourly[(station, gone + HOUR)]  # the origin right after the missing hour
        self.assertIsNone(row["pm25_lag_1"])
        self.assertEqual(row["pm25_last_missing"], 1.0)
        self.assertEqual(row["pm25_lag_3"], self.series(station).get(gone + HOUR - 3 * HOUR))
        self.assertEqual(row["pm25_age_hours"], 1.0)

    def test_time_features_are_cyclic_and_wind_direction_is_circular(self):
        rows = self.rows(self.built(origins(30, 31))[1])
        row = next(iter(rows.values()))
        hour = (row["origin_epoch"] % 86400) // 3600
        self.assertAlmostEqual(row["origin_hour_sin"], math.sin(2 * math.pi * hour / 24))
        self.assertAlmostEqual(row["origin_hour_cos"], math.cos(2 * math.pi * hour / 24))
        self.assertAlmostEqual(row["wx_now_wind_dir_sin"] ** 2 + row["wx_now_wind_dir_cos"] ** 2, 1.0)


class LeakageTests(FeatureCase):
    """A change that happens after an origin must not change that origin's features."""

    def compare(self, origin_hour, change, *, allowed=()):
        spec = origins(origin_hour, origin_hour)
        before = self.rows(self.built(spec)[1])
        change()
        after = self.rows(self.built(spec, name="changed")[1])
        self.assertEqual(before.keys(), after.keys())
        for key, row in before.items():
            for column in features.NUMERIC_FEATURES + ["persistence"]:
                if column in allowed:
                    continue
                self.assertEqual(row[column], after[key][column], (key, column))
        return before, after

    def test_a_future_pm25_value_does_not_change_the_features(self):
        origin = epoch(START) + 120 * HOUR

        def corrupt():
            self.pm25 = [{**r, "value_ug_m3": 999.0 if r["value_ug_m3"] is not None else None}
                         if epoch_of(r["hour_start"]) >= origin else r for r in self.pm25]

        before, after = self.compare(120, corrupt)
        self.assertNotEqual([r["target"] for r in before.values()],
                            [r["target"] for r in after.values()])  # only labels move

    def test_a_later_pm25_correction_of_a_past_hour_is_a_new_input_not_a_leak(self):
        # The batch product already resolved the revision; a *different generation* is a
        # different feature version. Within one generation the past is fixed, so the same
        # build twice gives identical rows.
        spec = origins(120, 121)
        self.assertEqual(self.rows(self.built(spec)[1]), self.rows(self.built(spec, name="again")[1]))

    def test_a_weather_vintage_fetched_after_the_origin_is_invisible(self):
        origin = epoch(START) + 120 * HOUR
        station = self.ids[0]

        def late_vintages():
            late = copy.deepcopy(self.weather)
            # a better observation of the last complete hour, but only fetched after O
            late.append(weather_row(f"loc:{station}", origin - HOUR, origin + 600,
                                    {"temperature_2m": 99.0}, vintage="late-now"))
            # a "forecast" for the target hour of horizon 5 that arrives after the origin
            late.append(weather_row(f"loc:{station}", origin + 4 * HOUR, origin + 7200,
                                    {"temperature_2m": -50.0}, vintage="late-forecast"))
            self.weather = _merge_vintages(late)

        self.compare(120, late_vintages)

    def test_a_forecast_vintage_fetched_before_the_origin_is_used_for_the_target_hour(self):
        origin = epoch(START) + 120 * HOUR
        station = self.ids[0]
        self.weather = [r for r in self.weather if not (
            r["location_id"] == f"loc:{station}" and epoch_of(r["valid_time"]) == origin + 4 * HOUR)]
        self.weather.append(weather_row(f"loc:{station}", origin + 4 * HOUR, origin - 1800,
                                        {"temperature_2m": 33.0, "wind_speed_10m": 2.0}))
        rows = self.rows(self.built(origins(120, 120))[1])
        row = rows[(station, origin, 5)]  # horizon 5 targets the hour starting O+4
        self.assertEqual(row["wx_tgt_temperature_2m"], 33.0)
        self.assertEqual(row["wx_tgt_age_hours"], 0.5)

    def test_without_an_available_vintage_the_weather_is_null_not_substituted(self):
        origin = epoch(START) + 120 * HOUR
        station = self.ids[0]
        self.weather = [r for r in self.weather if not (
            r["location_id"] == f"loc:{station}" and epoch_of(r["valid_time"]) == origin - HOUR)]
        self.weather.append(weather_row(f"loc:{station}", origin - HOUR, origin + 60,
                                        {"temperature_2m": 5.0}))  # available after O
        row = self.rows(self.built(origins(120, 120))[1])[(station, origin, 1)]
        self.assertIsNone(row["wx_now_temperature_2m"])
        self.assertIsNone(row["wx_now_age_hours"])

    def test_targets_are_the_untouched_reference_values(self):
        station = self.ids[0]
        origin = epoch(START) + 120 * HOUR
        reference = self.series(station)
        rows = self.rows(self.built(origins(120, 120))[1])
        for h in range(1, 25):
            row = rows[(station, origin, h)]
            want = reference.get(origin + (h - 1) * HOUR)
            self.assertEqual(row["target"], want)
            self.assertEqual(row["target_available"], want is not None)
        # noisy features scored against another generation's labels
        noisy = [{**r, "value_ug_m3": None if r["value_ug_m3"] is None else r["value_ug_m3"] * 3}
                 for r in self.pm25]
        scored = self.rows(self.built(origins(120, 120), pm25=noisy, targets=self.pm25, name="n")[1])
        self.assertEqual(scored[(station, origin, 3)]["target"], rows[(station, origin, 3)]["target"])
        self.assertEqual(scored[(station, origin, 3)]["pm25_lag_1"], rows[(station, origin, 3)]["pm25_lag_1"] * 3
                         if rows[(station, origin, 3)]["pm25_lag_1"] is not None else None)


def _merge_vintages(rows):
    """Collapse rows of the same (location, valid time) into one product row."""
    merged = {}
    for row in rows:
        held = merged.setdefault(row["key"], copy.deepcopy(row))
        if held is not row and held["vintages"] != row["vintages"]:
            known = {v["vintage_id"] for v in held["vintages"]}
            held["vintages"] += [v for v in row["vintages"] if v["vintage_id"] not in known]
    for row in merged.values():
        row["vintages"].sort(key=lambda v: v["vintage_order"], reverse=True)
    return list(merged.values())


class JoinPlanTests(FeatureCase):
    def plan(self, frame):
        return frame._jdf.queryExecution().executedPlan().toString()

    def test_the_executed_plans_use_the_declared_join_strategies(self):
        spec = origins(100, 103)
        optimised = self.plan(self.built(spec)[1])
        naive = self.plan(self.built(spec, optimised=False, name="naive")[1])
        self.assertIn("SortMergeJoin", optimised)
        self.assertIn("BroadcastHashJoin", optimised)
        self.assertEqual(optimised.count("BroadcastHashJoin"), 2)   # mapping and catalog only
        self.assertEqual(optimised.count("SortMergeJoin"), 3)  # weather now, weather target, labels
        self.assertNotIn("BroadcastHashJoin", naive)
        self.assertEqual(naive.count("SortMergeJoin"), 5)  # the dimensions join by sort-merge too

    def test_the_optimisation_does_not_change_the_result(self):
        spec = origins(100, 103)
        self.assertEqual(self.rows(self.built(spec)[1]),
                         self.rows(self.built(spec, optimised=False, name="naive")[1]))

    def test_the_optimised_plan_prunes_partitions_and_filters_early(self):
        optimised = self.built(origins(100, 103))[1]
        text = features.plans_text({"x": optimised})
        self.assertIn("PartitionFilters", text)
        self.assertIn("Scan parquet", text)


class StatisticsTests(FeatureCase):
    def test_station_statistics(self):
        spec = origins(60, 160)
        directory = write_products(spark, f"{self.root}/s", self.pm25, self.weather)
        pm25, _ = features.read_products(spark, directory, spec)
        hourly = self.built(spec, name="s2")[0]
        stats = features.time_series_statistics(pm25, hourly)
        station = self.ids[0]
        values = self.series(station)
        present = {t: v for t, v in values.items() if v is not None}
        pairs = [(v, present[t - HOUR]) for t, v in present.items() if t - HOUR in present]
        r = statistics.correlation([a for a, _ in pairs], [b for _, b in pairs])
        entry = stats["stations"][station]
        self.assertAlmostEqual(entry["autocorrelation"]["lag_1h"]["r"], r, places=9)
        self.assertEqual(entry["autocorrelation"]["lag_1h"]["pairs"], len(pairs))
        self.assertEqual(entry["hours_with_value"], len(present))
        median = entry["quantiles"]["0.5"]
        self.assertAlmostEqual(median, statistics.median(present.values()), delta=2.0)
        self.assertIn("temperature_2m", entry["corr_with_weather"])
        self.assertIsNone(entry["corr_with_weather"]["precipitation"]["r"])  # constant series
        json.dumps(stats)


class WriteFeaturesTests(FeatureCase):
    def test_write_features_manifest_partitions_and_plans(self):
        products = write_products(spark, f"{self.root}/g", self.pm25, self.weather)
        output = f"{self.root}/features/fv-test"
        spec = origins(100, 140)
        manifest = features.write_features(spark, products=products, context=self.context,
                                           output=output, origins=spec)
        self.assertEqual(manifest["feature_version"], "fv-test")
        counts = manifest["counts"]
        self.assertEqual(counts["examples"], len(self.ids) * 41 * 24)
        self.assertEqual(counts["stations"], len(self.ids))
        self.assertGreater(counts["with_target"], 0)
        self.assertEqual(set(common.read_json(spark, f"{output}/manifest.json")["columns"]),
                         {"keys", "numeric", "labels"})
        days = sorted(p.name for p in (__import__("pathlib").Path(output) / "features").glob("date=*"))
        self.assertEqual(days, ["date=2026-03-05", "date=2026-03-06"])
        plans = common.read_text(spark, f"{output}/plans.txt")
        self.assertIn("features_before", plans)
        self.assertIn("features_after", plans)
        self.assertIn("SortMergeJoin", plans)
        self.assertIn("BroadcastHashJoin", plans)
        stats = common.read_json(spark, f"{output}/stats.json")
        self.assertEqual(set(stats["stations"]), set(self.ids))
        with self.assertRaises(FileExistsError):
            features.write_features(spark, products=products, context=self.context,
                                    output=output, origins=spec)
        again = features.write_features(spark, products=products, context=self.context,
                                        output=output, origins=spec, overwrite=True)
        self.assertEqual(again["content_checksum_xxhash64"], manifest["content_checksum_xxhash64"])

    def test_origin_spec_validation(self):
        with self.assertRaises(ValueError):
            features.OriginSpec.parse("2026-03-01T00:30Z/2026-03-02T00:00Z")
        with self.assertRaises(ValueError):
            features.OriginSpec.parse("2026-03-02T00:00Z/2026-03-01T00:00Z")
        spec = features.OriginSpec.parse("2026-03-01T00:00Z/2026-03-01T05:00Z/2")
        self.assertEqual(spec.last, spec.start + 4 * HOUR)
        self.assertEqual(len(HISTORY_FEATURES), len(set(HISTORY_FEATURES)))
        self.assertEqual(timedelta(hours=1).total_seconds(), HOUR)


if __name__ == "__main__":
    unittest.main()
