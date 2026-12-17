"""P7.2–P7.6: training, splits, persistence metrics, inference and robustness on SYNTHETIC history.

Spark tests; skipped without the ``ml`` extra. They verify split separation, training-only
preprocessing, metric arithmetic, pipeline round-trip, prediction document validation and
noise-robustness cohort accounting. Synthetic numbers are never forecast results.
"""

import copy
import math
import shutil
import tempfile
import unittest
from datetime import UTC, datetime

from ml_support import (  # noqa: I001
    START, catalog_document, epoch, mapping_document, synthetic_history, write_products,
)

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    from ml import common, features, predict, robustness, train
    from streaming.batch_input import BatchContext
except ImportError as error:
    raise unittest.SkipTest(f"the ml extra is not installed: {error}") from error

HOUR = common.HOUR
spark = None


def setUpModule():
    global spark
    try:
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("ml-train-tests")
            .config("spark.driver.memory", "1g")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as error:  # noqa: BLE001
        raise unittest.SkipTest(f"Spark does not start: {error}") from error
    spark.sparkContext.setLogLevel("ERROR")
    features.configure(spark)


def tearDownModule():
    if spark is not None:
        spark.stop()


def _origin_epoch(hours_after_start: int) -> int:
    return epoch(START) + hours_after_start * HOUR


class SplitAndPolicyTests(unittest.TestCase):
    """Chronological split boundary/gap rules and promotion policy logic."""

    def test_split_enforces_at_least_24h_label_gap_and_minimum_span(self):
        first = _origin_epoch(48)
        last = _origin_epoch(48 + 7 * 24 - 1)  # exactly 168 hourly origins (7 days)
        plan = train.make_split(first, last)
        self.assertTrue(plan.derived)
        self.assertEqual(plan.gap_hours, 24)
        # Every train origin o satisfies o < validation_start - 24h, so o + 24h < validation_start.
        self.assertLessEqual(plan.train[1] + 24 * HOUR, plan.validation[0])
        self.assertLessEqual(plan.validation[1] + 24 * HOUR, plan.test[0])
        self.assertLess(plan.train[0], plan.train[1])
        self.assertLess(plan.validation[0], plan.validation[1])
        self.assertLess(plan.test[0], plan.test[1])

        with self.assertRaises(ValueError):
            train.make_split(first, last, gap_hours=23)
        with self.assertRaises(train.InsufficientHistory):
            train.make_split(first, first + 72 * HOUR)  # 73h < 168h
        with self.assertRaises(ValueError):
            train.make_split(first, last, validation_start=first + 96 * HOUR)
        with self.assertRaises(train.InsufficientHistory):
            # Gap of 24h collapses validation [val_start, test_start - 24h) to empty.
            train.make_split(
                first,
                last,
                validation_start=first + 96 * HOUR,
                test_start=first + 120 * HOUR,
            )

    def test_explicit_split_boundaries_are_frozen_without_overlap(self):
        first = _origin_epoch(48)
        last = _origin_epoch(215)
        val_start = _origin_epoch(140)
        test_start = _origin_epoch(180)
        plan = train.make_split(
            first, last, validation_start=val_start, test_start=test_start, gap_hours=24
        )
        self.assertFalse(plan.derived)
        self.assertEqual(plan.train, (first, val_start - 24 * HOUR))
        self.assertEqual(plan.validation, (val_start, test_start - 24 * HOUR))
        self.assertEqual(plan.test, (test_start, last + HOUR))
        described = plan.describe()
        self.assertEqual(described["schema"], train.SPLIT_SCHEMA)
        self.assertEqual(described["gap_hours"], 24)
        self.assertFalse(described["boundaries_derived_from_data"])

    def test_promotion_rule_promotes_only_when_validation_beats_persistence(self):
        def validation_payload(model_maes):
            horizons = [
                {
                    "horizon_hours": h,
                    "targets": 50,
                    "persistence_n": 50,
                    "persistence_mae": 5.0,
                    "persistence_rmse": 6.0,
                    "model_n": 50,
                    "model_mae": mae,
                    "model_rmse": mae + 1.0,
                    "common_n": 50,
                    "model_common_mae": mae,
                    "model_common_rmse": mae + 1.0,
                }
                for h, mae in enumerate(model_maes, start=1)
            ]
            overall_model = sum(model_maes) / len(model_maes)
            return {
                "horizons": horizons,
                "overall_micro": {
                    "model_common_mae": overall_model,
                    "persistence_mae": 5.0,
                },
            }

        # Wins 20/24 horizons (83.3% >= 75%) and lower overall MAE -> promoted.
        promoted = train.promotion_decision(
            validation_payload([4.0] * 20 + [5.5] * 4), share=0.75
        )
        self.assertTrue(promoted["promoted"])
        self.assertEqual(promoted["serving_policy"], "model")
        self.assertEqual(promoted["horizons_won"], 20)

        # Wins only 12/24 horizons (50% < 75%) -> serve persistence baseline.
        rejected_share = train.promotion_decision(
            validation_payload([3.0] * 12 + [5.5] * 12), share=0.75
        )
        self.assertFalse(rejected_share["promoted"])
        self.assertEqual(rejected_share["serving_policy"], "persistence")

        # Wins 18/24 horizons (75%) but overall MAE worse than persistence -> serve persistence.
        rejected_overall = train.promotion_decision(
            validation_payload([4.9] * 18 + [6.0] * 6), share=0.75
        )
        self.assertFalse(rejected_overall["promoted"])
        self.assertEqual(rejected_overall["serving_policy"], "persistence")

    def test_quality_status_and_robustness_condition_parsing(self):
        self.assertEqual(
            predict.quality_status(
                {"pm25_cov_24h": 0.0, "pm25_last_missing": 1.0, "persistence": None}, "model"
            ),
            "unavailable",
        )
        self.assertEqual(
            predict.quality_status(
                {"pm25_cov_24h": 0.8, "pm25_last_missing": 1.0, "persistence": None}, "persistence"
            ),
            "unavailable",
        )
        self.assertEqual(
            predict.quality_status(
                {"pm25_cov_24h": 0.8, "pm25_last_missing": 1.0, "persistence": None}, "model"
            ),
            "degraded",
        )
        self.assertEqual(
            predict.quality_status(
                {"pm25_cov_24h": 0.25, "pm25_last_missing": 0.0, "persistence": 10.0}, "model"
            ),
            "degraded",
        )
        self.assertEqual(
            predict.quality_status(
                {"pm25_cov_24h": 0.75, "pm25_last_missing": 0.0, "persistence": 10.0}, "model"
            ),
            "ok",
        )
        self.assertEqual(
            robustness.parse_conditions(["normal=/a", "noisy_preprocessed=/b"]),
            {"normal": "/a", "noisy_preprocessed": "/b"},
        )
        with self.assertRaises(ValueError):
            robustness.parse_conditions(["missing_equals"])
        with self.assertRaises(ValueError):
            robustness.parse_conditions(["normal=/a", "normal=/b"])


class TrainingPredictRobustnessTests(unittest.TestCase):
    """End-to-end Spark tests on a deterministic 6-station x 10-day SYNTHETIC history."""

    @classmethod
    def setUpClass(cls):
        cls.root = tempfile.mkdtemp(prefix="p7-train-test-")
        cls.pm25, cls.weather, cls.ids = synthetic_history(stations=6, days=10, seed=7)
        cls.context = BatchContext(
            catalog=catalog_document(cls.ids),
            mappings=mapping_document(cls.ids),
        )
        cls.products_dir = write_products(spark, f"{cls.root}/products-normal", cls.pm25, cls.weather)
        cls.features_dir = f"{cls.root}/features/fv-synth-1"
        cls.origins = features.OriginSpec(_origin_epoch(48), _origin_epoch(216))
        cls.manifest = features.write_features(
            spark,
            products=cls.products_dir,
            context=cls.context,
            output=cls.features_dir,
            origins=cls.origins,
        )
        cls.models_dir = f"{cls.root}/models"
        cls.card = train.train_model(
            spark,
            features_dir=cls.features_dir,
            models_dir=cls.models_dir,
            model_id="gbt-synth-1",
            max_iter=3,
            max_depth=2,
            seed=17,
            synthetic=True,
        )

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.root, ignore_errors=True)

    def test_persistence_and_model_metrics_match_hand_computation(self):
        from pyspark.ml import PipelineModel

        model = PipelineModel.load(self.card["artifact_path"])
        split = common.read_json(spark, f"{self.models_dir}/gbt-synth-1/split.json")
        test_low = common.epoch_of(split["test"]["origin_start"])
        test_high = common.epoch_of(split["test"]["origin_end_exclusive"])
        test_frame = (
            spark.read.parquet(f"{self.features_dir}/features")
            .drop("date")
            .where((F.col("origin_epoch") >= test_low) & (F.col("origin_epoch") < test_high))
        )
        scored = train.non_negative(model.transform(test_frame))
        computed = train.evaluate(scored)

        # Hand-compute per-horizon metrics from collected labelled rows.
        by_h: dict[int, list[dict]] = {}
        for row in scored.where("target_available").select(
            "horizon", "target", "prediction", "persistence"
        ).collect():
            by_h.setdefault(int(row["horizon"]), []).append(row.asDict())

        self.assertEqual(len(computed["horizons"]), 24)
        for entry in computed["horizons"]:
            h = entry["horizon_hours"]
            rows = by_h[h]
            self.assertEqual(entry["targets"], len(rows))
            pers_errors = [r["persistence"] - r["target"] for r in rows if r["persistence"] is not None]
            model_errors = [r["prediction"] - r["target"] for r in rows if r["prediction"] is not None]
            common_errors = [
                r["prediction"] - r["target"]
                for r in rows
                if r["persistence"] is not None and r["prediction"] is not None
            ]
            self.assertEqual(entry["persistence_n"], len(pers_errors))
            self.assertEqual(entry["persistence_missing"], len(rows) - len(pers_errors))
            self.assertEqual(entry["common_n"], len(common_errors))
            self.assertAlmostEqual(
                entry["persistence_mae"],
                sum(abs(e) for e in pers_errors) / len(pers_errors),
                places=9,
            )
            self.assertAlmostEqual(
                entry["persistence_rmse"],
                math.sqrt(sum(e * e for e in pers_errors) / len(pers_errors)),
                places=9,
            )
            self.assertAlmostEqual(
                entry["model_mae"],
                sum(abs(e) for e in model_errors) / len(model_errors),
                places=9,
            )
            self.assertAlmostEqual(
                entry["model_common_mae"],
                sum(abs(e) for e in common_errors) / len(common_errors),
                places=9,
            )

    def test_saved_artifacts_split_gap_and_immutability(self):
        model_root = f"{self.models_dir}/gbt-synth-1"
        card = common.read_json(spark, f"{model_root}/model_card.json")
        metrics = common.read_json(spark, f"{model_root}/metrics.json")
        split = common.read_json(spark, f"{model_root}/split.json")

        self.assertTrue(card["synthetic"])
        self.assertEqual(card["feature_version"], "fv-synth-1")
        self.assertEqual(card["model"]["type"], "GBTRegressor")
        self.assertTrue(card["model"]["horizon_is_feature"])
        self.assertIn("validation", card["api_metrics"])
        self.assertIn("test", card["api_metrics"])
        self.assertEqual(len(metrics["splits"]["test"]["horizons"]), 24)
        self.assertTrue(any("SYNTHETIC" in note for note in card["limitations"]))

        # Verify no label crosses split boundaries.
        train_end = common.epoch_of(split["train"]["origin_end_exclusive"])
        val_start = common.epoch_of(split["validation"]["origin_start"])
        val_end = common.epoch_of(split["validation"]["origin_end_exclusive"])
        test_start = common.epoch_of(split["test"]["origin_start"])
        self.assertGreaterEqual(val_start - train_end, 24 * HOUR)
        self.assertGreaterEqual(test_start - val_end, 24 * HOUR)

        # Model directory is immutable unless --overwrite is explicitly set.
        with self.assertRaises(FileExistsError):
            train.train_model(
                spark,
                features_dir=self.features_dir,
                models_dir=self.models_dir,
                model_id="gbt-synth-1",
                max_iter=2,
                max_depth=2,
                synthetic=True,
            )

    def test_altering_test_values_cannot_change_train_fitted_transforms(self):
        from pyspark.ml import PipelineModel
        from pyspark.ml.feature import ImputerModel, StringIndexerModel

        split = common.read_json(spark, f"{self.models_dir}/gbt-synth-1/split.json")
        test_start = common.epoch_of(split["test"]["origin_start"])
        val_start = common.epoch_of(split["validation"]["origin_start"])
        val_end = common.epoch_of(split["validation"]["origin_end_exclusive"])

        # Write two identically ordered copies: one clean, one with test-split rows heavily perturbed.
        clean_dir = f"{self.root}/features/fv-clean-ordered"
        perturbed_dir = f"{self.root}/features/fv-perturbed-test"
        raw = spark.read.parquet(f"{self.features_dir}/features")
        order = ["station_id", "origin_epoch", "horizon"]
        (
            raw.coalesce(1)
            .sortWithinPartitions(*order)
            .write.mode("overwrite")
            .partitionBy("date")
            .parquet(f"{clean_dir}/features")
        )
        common.write_json(spark, f"{clean_dir}/manifest.json", self.manifest)
        perturbed = (
            raw.withColumn(
                "pm25_lag_1",
                F.when(F.col("origin_epoch") >= test_start, F.lit(9999.0)).otherwise(F.col("pm25_lag_1")),
            )
            .withColumn(
                "wx_now_temperature_2m",
                F.when(F.col("origin_epoch") >= test_start, F.lit(-500.0)).otherwise(
                    F.col("wx_now_temperature_2m")
                ),
            )
            .withColumn(
                "target",
                F.when(F.col("origin_epoch") >= test_start, F.lit(8888.0)).otherwise(F.col("target")),
            )
        )
        (
            perturbed.coalesce(1)
            .sortWithinPartitions(*order)
            .write.mode("overwrite")
            .partitionBy("date")
            .parquet(f"{perturbed_dir}/features")
        )
        common.write_json(spark, f"{perturbed_dir}/manifest.json", self.manifest)

        clean_card = train.train_model(
            spark,
            features_dir=clean_dir,
            models_dir=self.models_dir,
            model_id="gbt-synth-clean-ord",
            max_iter=3,
            max_depth=2,
            seed=17,
            synthetic=True,
        )
        perturbed_card = train.train_model(
            spark,
            features_dir=perturbed_dir,
            models_dir=self.models_dir,
            model_id="gbt-synth-perturbed",
            max_iter=3,
            max_depth=2,
            seed=17,
            synthetic=True,
        )
        m1 = PipelineModel.load(clean_card["artifact_path"])
        m2 = PipelineModel.load(perturbed_card["artifact_path"])

        # Train-fitted Imputer medians and StringIndexer labels must be identical.
        imp1 = next(s for s in m1.stages if isinstance(s, ImputerModel))
        imp2 = next(s for s in m2.stages if isinstance(s, ImputerModel))
        self.assertEqual(imp1.surrogateDF.collect(), imp2.surrogateDF.collect())
        idx1 = next(s for s in m1.stages if isinstance(s, StringIndexerModel))
        idx2 = next(s for s in m2.stages if isinstance(s, StringIndexerModel))
        self.assertEqual(idx1.labels, idx2.labels)
        self.assertEqual(clean_card["features"], perturbed_card["features"])

        # Validation predictions must be bit-for-bit identical.
        val = raw.drop("date").where(
            (F.col("origin_epoch") >= val_start) & (F.col("origin_epoch") < val_end)
        )
        p1 = {
            (r["station_id"], r["origin_epoch"], int(r["horizon"])): r["prediction"]
            for r in m1.transform(val).select("station_id", "origin_epoch", "horizon", "prediction").collect()
        }
        p2 = {
            (r["station_id"], r["origin_epoch"], int(r["horizon"])): r["prediction"]
            for r in m2.transform(val).select("station_id", "origin_epoch", "horizon", "prediction").collect()
        }
        self.assertEqual(p1, p2)

    def test_pipeline_inference_round_trip_unseen_station_and_document_validation(self):
        try:
            from database import forecasts as store
        except ImportError:
            self.skipTest("pymongo is not installed")

        # Add an unseen station to verify handleInvalid="keep" encoding and a station with
        # all-unusable 24h history to verify explicit "unavailable" rows.
        origin_epoch = _origin_epoch(215)
        origin_iso = common.text_of(origin_epoch)
        pm25_extra = copy.deepcopy(self.pm25)
        unseen = "synthetic:unseen-99"
        for h in range(215 - 24, 215):
            pm25_extra.append(
                {
                    "key": f"pm25|{unseen}|{common.text_of(_origin_epoch(h))}",
                    "station_id": unseen,
                    "hour_start": common.text_of(_origin_epoch(h)),
                    "value_ug_m3": 18.0,
                    "usable": True,
                    "reason": None,
                    "coverage": 1.0,
                    "coverage_reason": None,
                    "observation_count": 1,
                    "usable_count": 1,
                    "quality_flags": [],
                    "warnings": [],
                    "date": common.text_of(_origin_epoch(h))[:10],
                }
            )
        # Wipe usable values for synthetic:6 in the 24h before origin (keep unusable null row).
        blank_station = self.ids[-1]
        for row in pm25_extra:
            if row["station_id"] == blank_station and common.epoch_of(row["hour_start"]) >= _origin_epoch(215 - 24):
                row["value_ug_m3"] = None
                row["usable"] = False
                row["coverage"] = 0.0

        inf_products = write_products(spark, f"{self.root}/products-inf", pm25_extra, self.weather)
        card_model = copy.deepcopy(self.card)
        card_model["promotion"] = {**card_model["promotion"], "promoted": True, "serving_policy": "model"}
        rows_model = predict.forecast_rows(
            spark,
            products=inf_products,
            context=self.context,
            card=card_model,
            origin=origin_iso,
            produced_at=datetime(2026, 3, 10, 0, 5, tzinfo=UTC),
            model_path=f"{self.models_dir}/gbt-synth-1",
        )
        self.assertEqual(len(rows_model), (len(self.ids) + 1) * 24)
        unseen_rows = [r for r in rows_model if r["station_id"] == unseen]
        self.assertEqual(len(unseen_rows), 24)
        self.assertTrue(all(r["prediction_ug_m3"] is not None and r["prediction_ug_m3"] >= 0.0 for r in unseen_rows))

        blank_rows = [r for r in rows_model if r["station_id"] == blank_station]
        self.assertEqual({r["quality_status"] for r in blank_rows}, {"unavailable"})
        self.assertTrue(all(r["prediction_ug_m3"] is None for r in blank_rows))

        # Every emitted row must satisfy the MongoDB predictions validator schema.
        required = set(store.VALIDATORS[store.PREDICTIONS]["$jsonSchema"]["required"])
        for row in rows_model:
            doc = store.prediction_document(row, scope="live", run_id="live")
            self.assertFalse(required - set(doc))
            self.assertEqual(doc["input_cutoff"], doc["origin"])
            self.assertEqual(
                int((doc["valid_time"] - doc["origin"]).total_seconds()),
                doc["horizon_hours"] * HOUR,
            )

        # Baseline serving policy labels rows with persistence:<model_id>.
        card_base = copy.deepcopy(self.card)
        card_base["promotion"] = {
            **card_base["promotion"],
            "promoted": False,
            "serving_policy": "persistence",
        }
        rows_base = predict.forecast_rows(
            spark,
            products=inf_products,
            context=self.context,
            card=card_base,
            origin=origin_iso,
            model_path=f"{self.models_dir}/gbt-synth-1",
        )
        self.assertEqual({r["model_id"] for r in rows_base}, {"persistence:gbt-synth-1"})
        self.assertEqual({r["serving_policy"] for r in rows_base}, {"persistence"})

    def test_noise_robustness_reports_coverage_and_common_cohort(self):
        # Build noisy_preprocessed (slightly perturbed values) and noisy_untreated (drops one station
        # completely to simulate unrepresentable raw rows) against the same normal reference targets.
        noisy_prep_pm25 = [
            {**r, "value_ug_m3": None if r["value_ug_m3"] is None else r["value_ug_m3"] * 1.15}
            for r in self.pm25
        ]
        dropped_station = self.ids[0]
        noisy_untreated_pm25 = [r for r in self.pm25 if r["station_id"] != dropped_station]

        prep_products = write_products(spark, f"{self.root}/products-noisy-prep", noisy_prep_pm25, self.weather)
        untreated_products = write_products(
            spark, f"{self.root}/products-noisy-untreated", noisy_untreated_pm25, self.weather
        )
        fv_prep = f"{self.root}/features/fv-noisy-prep"
        fv_untreated = f"{self.root}/features/fv-noisy-untreated"
        features.write_features(
            spark,
            products=prep_products,
            targets_products=self.products_dir,
            context=self.context,
            output=fv_prep,
            origins=self.origins,
        )
        features.write_features(
            spark,
            products=untreated_products,
            targets_products=self.products_dir,
            context=self.context,
            output=fv_untreated,
            origins=self.origins,
        )
        report = robustness.run(
            spark,
            model_dir=f"{self.models_dir}/gbt-synth-1",
            reference=self.features_dir,
            conditions={
                "normal": self.features_dir,
                "noisy_untreated": fv_untreated,
                "noisy_preprocessed": fv_prep,
            },
        )
        self.assertEqual(report["schema"], robustness.SCHEMA)
        self.assertEqual(report["not_evaluated"], [])
        self.assertGreater(report["cohort_targets"], 0)
        untreated = report["conditions"]["noisy_untreated"]
        normal = report["conditions"]["normal"]
        self.assertGreater(untreated["inference_failures"], 0)
        self.assertLess(untreated["coverage_of_reference_cohort"], normal["coverage_of_reference_cohort"])
        self.assertEqual(report["common_cohort_size"], untreated["common_cohort"]["model"]["n"])
        self.assertEqual(len(report["per_horizon"]), 24)
        saved = common.read_json(spark, f"{self.models_dir}/gbt-synth-1/robustness.json")
        self.assertEqual(saved["cohort_targets"], report["cohort_targets"])

        # Omitting a condition must list it explicitly in not_evaluated instead of inventing it.
        partial = robustness.run(
            spark,
            model_dir=f"{self.models_dir}/gbt-synth-1",
            reference=self.features_dir,
            conditions={"normal": self.features_dir, "noisy_preprocessed": fv_prep},
            output=f"{self.root}/robustness-partial.json",
        )
        self.assertEqual(partial["not_evaluated"], ["noisy_untreated"])


if __name__ == "__main__":
    unittest.main()
