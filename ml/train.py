"""Train and evaluate the pooled GBT forecaster against persistence (P7.2/P7.3).

    python -m ml.train --features <features root>/<feature_version> \\
        --models <models root> --model-id <model_id> \\
        [--validation-start ISO --test-start ISO] [--gap-hours 24] [--max-iter 40] [--tune]

Split. Origins are split by time with one boundary for all stations. Explicit
``--validation-start``/``--test-start`` are frozen as given; otherwise the earliest 60%
of the usable origin timeline trains, the next 20% validates and the last 20% tests.
Train origins stop ``gap_hours`` (>= 24) before the validation boundary and validation
origins stop that long before the test boundary, so no 24-hour label of one split ends
inside the next. History features of an origin may reach into earlier splits: those
observations were available. Too little history raises ``InsufficientHistory``: P7 is
not evaluated on a timeline that cannot support it.

Model. One ``Pipeline``: ``SQLTransformer`` (missingness indicators) -> ``Imputer``
(median, fitted on the training split only) -> ``StringIndexer`` + ``OneHotEncoder``
(station, unseen stations get their own bucket) -> ``VectorAssembler`` ->
``GBTRegressor`` (horizon 1-24 is a feature; no recursion). Features that are entirely
null in the training split are dropped and recorded.

Decision. The learned model is *promoted* only if, on the validation split and on the
cohort where persistence exists, it has a lower MAE than persistence for at least
``--promotion-share`` of the evaluable horizons and a lower overall MAE. Otherwise the
labeled persistence baseline is what gets served. The test split is scored once, after
that decision, and never influences it.

Output ``<models>/<model_id>/``: ``pipeline/`` (Spark ML), ``model_card.json``,
``metrics.json``, ``split.json``.
"""

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml import common
from ml.common import HOUR
from ml.features import HORIZONS, NULLABLE_FEATURES, NUMERIC_FEATURES
from streaming.batch_input import check_name

MODEL_SCHEMA = "model-card-v1"
METRICS_SCHEMA = "metrics-v1"
SPLIT_SCHEMA = "split-v1"
SPLITS = ("train", "validation", "test")
MIN_GAP_HOURS = max(HORIZONS)
PERSISTENCE_ID = "persistence-v1"
DEFAULT_SHARE = 0.75
MIN_HORIZON_TARGETS = 20
LIMITATIONS = [
    "Targets are normal-reference PM2.5 station-hours; corrupted labels are never used.",
    "Historical weather is retrospective unless the products carry real forecast vintages; "
    "target-hour weather is null whenever no vintage was available at the origin.",
    "Predictions are point estimates; no uncertainty band is claimed.",
    "Accuracy is only meaningful when trained on genuine history (P1), never on synthetic data.",
]


class InsufficientHistory(ValueError):
    """The usable timeline cannot support a chronological train/validation/test split."""


# --- Split -------------------------------------------------------------------------------


@dataclass(frozen=True)
class SplitPlan:
    """Origin ranges ``[start, end)`` in epoch seconds, one shared boundary per split."""

    train: tuple[int, int]
    validation: tuple[int, int]
    test: tuple[int, int]
    gap_hours: int
    derived: bool

    def bounds(self, split: str) -> tuple[int, int]:
        return getattr(self, split)

    def describe(self) -> dict[str, Any]:
        return {
            "schema": SPLIT_SCHEMA, "gap_hours": self.gap_hours,
            "boundaries_derived_from_data": self.derived,
            **{name: {"origin_start": common.text_of(self.bounds(name)[0]),
                      "origin_end_exclusive": common.text_of(self.bounds(name)[1])}
               for name in SPLITS},
            "rule": "train origins end gap_hours before the validation boundary and validation "
                    "origins gap_hours before the test boundary; labels of origin o end by "
                    "o + 24 h, so no label crosses a boundary",
        }


def make_split(first: int, last: int, *, validation_start: int | None = None,
               test_start: int | None = None, gap_hours: int = MIN_GAP_HOURS,
               min_span_hours: int = 7 * 24) -> SplitPlan:
    """Boundaries from the first and last origin that has a label (inclusive)."""
    if gap_hours < MIN_GAP_HOURS:
        raise ValueError(f"gap_hours must be at least {MIN_GAP_HOURS} (the longest horizon)")
    span = last - first + HOUR
    if span < min_span_hours * HOUR:
        raise InsufficientHistory(
            f"the labelled origins cover {span // HOUR} h; at least {min_span_hours} h are "
            "needed for a train/validation/test split. Acquire more history instead of "
            "evaluating on this.")
    derived = validation_start is None and test_start is None
    if (validation_start is None) != (test_start is None):
        raise ValueError("give both --validation-start and --test-start, or neither")
    if validation_start is None or test_start is None:
        validation_start = first + int(0.6 * span) // HOUR * HOUR
        test_start = first + int(0.8 * span) // HOUR * HOUR
    for name, value in (("validation start", validation_start), ("test start", test_start)):
        common.whole_hour(value, name)
    gap = gap_hours * HOUR
    plan = SplitPlan(
        train=(first, validation_start - gap), validation=(validation_start, test_start - gap),
        test=(test_start, last + HOUR), gap_hours=gap_hours, derived=derived)
    if not (first < validation_start - gap and validation_start < test_start - gap
            and test_start <= last):
        raise InsufficientHistory(
            "the boundaries leave an empty split once the label gaps are removed")
    return plan


def split_filter(plan: SplitPlan, split: str) -> Any:
    low, high = plan.bounds(split)
    return (F.col("origin_epoch") >= low) & (F.col("origin_epoch") < high)


# --- Model --------------------------------------------------------------------------------


def missing_name(column: str) -> str:
    return f"{column}__missing"


def build_pipeline(*, numeric_nullable: list[str], indicators: list[str], max_iter: int,
                   max_depth: int, step_size: float, seed: int) -> Any:
    """The unfitted pipeline; every fitted part sees only the training split."""
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import (
        Imputer,
        OneHotEncoder,
        SQLTransformer,
        StringIndexer,
        VectorAssembler,
    )
    from pyspark.ml.regression import GBTRegressor

    stages: list[Any] = []
    if indicators:
        flags = ", ".join(f"CASE WHEN `{c}` IS NULL THEN 1.0 ELSE 0.0 END AS `{missing_name(c)}`"
                          for c in indicators)
        stages.append(SQLTransformer(statement=f"SELECT *, {flags} FROM __THIS__"))
    if numeric_nullable:
        stages.append(Imputer(strategy="median", inputCols=numeric_nullable,
                              outputCols=[f"{c}__imp" for c in numeric_nullable]))
    stages += [
        StringIndexer(inputCol="station_id", outputCol="station_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["station_idx"], outputCols=["station_vec"],
                      handleInvalid="keep", dropLast=False),
    ]
    dense = [c for c in NUMERIC_FEATURES if c not in NULLABLE_FEATURES]
    assembled = (dense + [f"{c}__imp" for c in numeric_nullable]
                 + [missing_name(c) for c in indicators] + ["station_vec"])
    stages += [
        VectorAssembler(inputCols=assembled, outputCol="features", handleInvalid="error"),
        GBTRegressor(featuresCol="features", labelCol="target", predictionCol="prediction",
                     maxIter=max_iter, maxDepth=max_depth, stepSize=step_size, seed=seed,
                     subsamplingRate=0.8),
    ]
    return Pipeline(stages=stages), assembled


def choose_columns(train: DataFrame) -> dict[str, Any]:
    """Decide the nullable inputs from the training split alone."""
    nulls = train.agg(F.count("*").alias("rows"), *[
        F.count(F.col(c)).alias(c) for c in NULLABLE_FEATURES]).first().asDict()
    rows = nulls.pop("rows")
    kept = [c for c in NULLABLE_FEATURES if nulls[c] > 0]
    return {
        "train_rows": rows,
        "numeric_nullable": kept,
        "dropped_all_null": [c for c in NULLABLE_FEATURES if nulls[c] == 0],
        "indicators": [c for c in kept if nulls[c] < rows],
    }


def non_negative(frame: DataFrame) -> DataFrame:
    """Concentrations cannot be negative: clip the raw regression output at 0 (preserve nulls)."""
    return frame.withColumn(
        "prediction",
        F.when(F.col("prediction").isNotNull(), F.greatest(F.col("prediction"), F.lit(0.0))),
    )


# --- Metrics -------------------------------------------------------------------------------


def _errors(frame: DataFrame) -> DataFrame:
    return (frame.where("target_available")
            .withColumn("err_model", F.col("prediction") - F.col("target"))
            .withColumn("err_base", F.col("persistence") - F.col("target")))


def _aggregates() -> list[Any]:
    common_cohort = F.col("persistence").isNotNull()
    em, eb = F.col("err_model"), F.col("err_base")
    return [
        F.count("*").alias("targets"),
        F.count("persistence").alias("persistence_n"),
        F.avg(F.abs(eb)).alias("persistence_mae"),
        F.sqrt(F.avg(eb * eb)).alias("persistence_rmse"),
        F.count("prediction").alias("model_n"),
        F.avg(F.abs(em)).alias("model_mae"),
        F.sqrt(F.avg(em * em)).alias("model_rmse"),
        F.count(F.when(common_cohort, F.col("prediction"))).alias("common_n"),
        F.avg(F.when(common_cohort, F.abs(em))).alias("model_common_mae"),
        F.sqrt(F.avg(F.when(common_cohort, em * em))).alias("model_common_rmse"),
    ]


def _clean(row: dict[str, Any]) -> dict[str, Any]:
    return {k: (None if isinstance(v, float) and v != v else v) for k, v in row.items()}


def evaluate(frame: DataFrame) -> dict[str, Any]:
    """Per-horizon, overall (micro) and per-station metrics of model and persistence.

    ``frame`` has ``prediction`` and ``persistence`` per example. Persistence needs an
    available last hour; examples without it are counted (``persistence_missing``), not
    dropped from ``targets``. ``model_common_*`` repeats the model's error on exactly the
    cohort persistence can score, which is the fair side-by-side comparison.
    """
    errors = _errors(non_negative(frame) if "prediction" in frame.columns else frame)
    horizons = [
        {"horizon_hours": int(r["horizon"]), **_clean(r.asDict())}
        for r in errors.groupBy("horizon").agg(*_aggregates()).orderBy("horizon").collect()]
    for row in horizons:
        row.pop("horizon", None)
        row["persistence_missing"] = row["targets"] - row["persistence_n"]
        row["coverage_model"] = row["model_n"] / row["targets"] if row["targets"] else None
    overall = _clean(errors.agg(*_aggregates()).first().asDict())
    stations = {
        r["station_id"]: _clean({k: v for k, v in r.asDict().items() if k != "station_id"})
        for r in errors.groupBy("station_id").agg(*_aggregates()).collect()}
    macro = {}
    for key in ("model_common_mae", "persistence_mae"):
        values = [s[key] for s in stations.values() if s[key] is not None]
        macro[key] = sum(values) / len(values) if values else None
    return {"horizons": horizons, "overall_micro": overall,
            "overall_macro_station": {**macro, "stations": len(stations)},
            "by_station": stations}


def promotion_decision(validation: dict[str, Any], *, share: float,
                       min_targets: int = MIN_HORIZON_TARGETS) -> dict[str, Any]:
    """Apply the promotion rule to validation metrics only."""
    evaluable = [h for h in validation["horizons"]
                 if h["common_n"] >= min_targets and h["model_common_mae"] is not None
                 and h["persistence_mae"] is not None]
    wins = [h["horizon_hours"] for h in evaluable if h["model_common_mae"] < h["persistence_mae"]]
    overall = validation["overall_micro"]
    better_overall = (overall["model_common_mae"] is not None
                      and overall["persistence_mae"] is not None
                      and overall["model_common_mae"] < overall["persistence_mae"])
    enough = len(evaluable) >= len(HORIZONS) // 2
    promoted = bool(enough and better_overall and wins and len(wins) / len(evaluable) >= share)
    return {
        "rule": (f"promote only if the model's validation MAE is lower than persistence's on the "
                 f"common cohort for at least {share:.0%} of the evaluable horizons (>= "
                 f"{min_targets} common targets each, at least {len(HORIZONS) // 2} evaluable "
                 "horizons) and its overall validation MAE is lower; otherwise serve persistence"),
        "share_required": share, "evaluable_horizons": len(evaluable),
        "horizons_won": len(wins), "winning_horizons": wins,
        "overall_validation_mae_better": better_overall,
        "promoted": promoted,
        "serving_policy": "model" if promoted else "persistence",
    }


def summary_for_api(split_metrics: dict[str, Any]) -> list[dict[str, Any]]:
    """The compact per-horizon rows the API serves (same numbers as ``metrics.json``)."""
    keep = ("targets", "persistence_n", "persistence_mae", "persistence_rmse", "model_n",
            "model_mae", "model_rmse", "common_n", "model_common_mae", "model_common_rmse")
    return [{"horizon_hours": h["horizon_hours"], **{k: h[k] for k in keep}}
            for h in split_metrics["horizons"]]


# --- Training run ----------------------------------------------------------------------------


def fit_model(train: DataFrame, columns: dict[str, Any], params: dict[str, Any]) -> Any:
    pipeline, assembled = build_pipeline(
        numeric_nullable=columns["numeric_nullable"], indicators=columns["indicators"],
        max_iter=params["max_iter"], max_depth=params["max_depth"],
        step_size=params["step_size"], seed=params["seed"])
    return pipeline.fit(train), assembled


def train_model(
    spark: SparkSession, *, features_dir: str, models_dir: str, model_id: str,
    validation_start: str | None = None, test_start: str | None = None,
    gap_hours: int = MIN_GAP_HOURS, min_span_hours: int = 7 * 24,
    max_iter: int = 40, max_depth: int = 5, step_size: float = 0.1, seed: int = 17,
    tune: bool = False, promotion_share: float = DEFAULT_SHARE, synthetic: bool = False,
    overwrite: bool = False,
) -> dict[str, Any]:
    """Fit, evaluate, decide, save. Returns the model card."""
    from pyspark.storagelevel import StorageLevel

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    check_name(model_id, "model_id")
    target_dir = f"{models_dir.rstrip('/')}/{model_id}"
    if not overwrite and common.exists(spark, f"{target_dir}/model_card.json"):
        raise FileExistsError(f"{target_dir} exists: a model is immutable; use a new --model-id")
    manifest = common.read_json(spark, f"{features_dir.rstrip('/')}/manifest.json")
    examples = spark.read.parquet(f"{features_dir.rstrip('/')}/features").drop("date")
    labelled = examples.where("target_available")
    bounds = labelled.agg(F.min("origin_epoch"), F.max("origin_epoch")).first()
    if bounds[0] is None:
        raise InsufficientHistory("no example has a target: there is nothing to train on")
    validation_start = validation_start or None
    test_start = test_start or None
    plan = make_split(
        bounds[0], bounds[1], gap_hours=gap_hours, min_span_hours=min_span_hours,
        validation_start=None if validation_start is None else common.epoch_of(validation_start),
        test_start=None if test_start is None else common.epoch_of(test_start))
    frames = {name: labelled.where(split_filter(plan, name)) for name in SPLITS}
    train = frames["train"].persist(StorageLevel.MEMORY_AND_DISK)
    try:
        columns = choose_columns(train)
        counts = {name: frame.agg(F.count("*").alias("examples"),
                                  F.countDistinct("origin_epoch").alias("origins"),
                                  F.countDistinct("station_id").alias("stations")
                                  ).first().asDict() for name, frame in frames.items()}
        counts["excluded_without_target"] = {
            name: examples.where(split_filter(plan, name)).where(~F.col("target_available")).count()
            for name in SPLITS}
        for name in SPLITS:
            if counts[name]["examples"] == 0:
                raise InsufficientHistory(f"the {name} split has no labelled example")
        base = {"max_iter": max_iter, "max_depth": max_depth, "step_size": step_size, "seed": seed}
        trials: list[dict[str, Any]] = []
        iters = list(dict.fromkeys((20, max_iter)))
        grid = [base] if not tune else [
            {**base, "max_depth": d, "max_iter": i} for d in (3, 5) for i in iters]
        best: tuple[float, dict[str, Any], Any, list[str], dict[str, Any]] | None = None
        for params in grid:
            model, assembled = fit_model(train, columns, params)
            scored = evaluate(model.transform(frames["validation"]))
            mae = scored["overall_micro"]["model_mae"]
            trials.append({"params": params, "validation_model_mae": mae})
            if mae is not None and (best is None or mae < best[0]):
                best = (mae, params, model, assembled, scored)
        if best is None:
            raise InsufficientHistory("no fitted model produced a validation score")
        _, params, model, assembled, validation = best
        decision = promotion_decision(validation, share=promotion_share)
        # The test split is read only now that the policy is frozen.
        test = evaluate(model.transform(frames["test"]))
        train_metrics = evaluate(model.transform(frames["train"]))
    finally:
        train.unpersist()

    model.write().overwrite().save(f"{target_dir}/pipeline")
    metrics = {
        "schema": METRICS_SCHEMA, "model_id": model_id,
        "aggregation": "micro: pooled over stations per horizon; macro: unweighted mean over "
                       "stations of the horizon-pooled MAE. model_common_* is the model on the "
                       "cohort where persistence is available.",
        "splits": {"train": train_metrics, "validation": validation, "test": test},
    }
    gbt = model.stages[-1]
    card = {
        "schema": MODEL_SCHEMA, "model_id": model_id,
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "synthetic": synthetic,
        "artifact_path": f"{target_dir}/pipeline",
        "feature_version": manifest["feature_version"],
        "feature_manifest": {k: manifest[k] for k in ("inputs", "origins", "counts",
                                                      "content_checksum_xxhash64", "code")},
        "data_window": {"first_labelled_origin": common.text_of(bounds[0]),
                        "last_labelled_origin": common.text_of(bounds[1])},
        "split": plan.describe(), "counts": counts,
        "target": "normal-reference PM2.5 value (ug/m3) of the hour that ends at origin + horizon",
        "features": {"inputs_to_vector": assembled, "dropped_all_null_in_train": columns["dropped_all_null"],
                     "missing_indicators": [missing_name(c) for c in columns["indicators"]],
                     "imputation": "median, fitted on the training split only",
                     "station_encoding": "StringIndexer(handleInvalid=keep) + OneHotEncoder "
                                         "(dropLast=False); unseen stations share one extra bucket",
                     "prediction_postprocessing": "clipped at 0"},
        "model": {"type": "GBTRegressor", "horizon_is_feature": True, "params": params,
                  "trees": len(gbt.trees), "tuning_trials": trials},
        "promotion": decision,
        "api_metrics": {name: summary_for_api(metrics["splits"][name])
                        for name in ("validation", "test")},
        "metrics_summary": {name: {"overall_micro": metrics["splits"][name]["overall_micro"]}
                            for name in SPLITS},
        "code": common.code_version(), "spark_version": spark.version,
        "limitations": LIMITATIONS + (["SYNTHETIC data: these numbers are not results."]
                                      if synthetic else []),
    }
    common.write_json(spark, f"{target_dir}/split.json", plan.describe() | {"counts": counts})
    common.write_json(spark, f"{target_dir}/metrics.json", metrics)
    common.write_json(spark, f"{target_dir}/model_card.json", card)
    return card


def register(card: dict[str, Any], *, uri: str, database: str, scope: str, run_id: str,
             activate: bool) -> None:
    """Record the model in MongoDB (``models`` collection)."""
    from database import MongoDB
    from database import forecasts as store

    with MongoDB(uri, database) as repository:
        store.initialize_forecasts(repository.db, scope)
        store.register_model(repository.db, store.model_document(card, scope=scope, run_id=run_id))
        if activate:
            store.activate_model(repository.db, card["model_id"], scope=scope, run_id=run_id)


def parser() -> argparse.ArgumentParser:
    import os

    result = argparse.ArgumentParser(description="Train the PM2.5 forecaster and compare it with persistence.")
    result.add_argument("--features", required=True, help="<features root>/<feature_version>")
    result.add_argument("--models", required=True, help="<models root>; the model goes to <models>/<model-id>")
    result.add_argument("--model-id", required=True)
    result.add_argument("--validation-start", help="ISO time; with --test-start freezes the split")
    result.add_argument("--test-start")
    result.add_argument("--gap-hours", type=int, default=MIN_GAP_HOURS)
    result.add_argument("--min-span-hours", type=int, default=7 * 24)
    result.add_argument("--max-iter", type=int, default=40)
    result.add_argument("--max-depth", type=int, default=5)
    result.add_argument("--step-size", type=float, default=0.1)
    result.add_argument("--seed", type=int, default=17)
    result.add_argument("--tune", action="store_true",
                        help="chronological search over a 4-point grid (depth 3/5 x iterations)")
    result.add_argument("--promotion-share", type=float, default=DEFAULT_SHARE)
    result.add_argument("--synthetic", action="store_true", help="label the model card as synthetic")
    result.add_argument("--overwrite", action="store_true")
    result.add_argument("--database", help="register the model in this MongoDB database")
    result.add_argument("--scope", choices=("live", "experiment"), default="live")
    result.add_argument("--run-id", default="live")
    result.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"))
    result.add_argument("--no-activate", action="store_true",
                        help="register the model without making it the served one")
    result.add_argument("--master", help="default: SPARK_MASTER, else spark-defaults")
    return result


def main(argv: list[str] | None = None) -> int:
    import os

    args = parser().parse_args(argv)
    spark = common.spark_session(f"ml-train-{args.model_id}", args.master or os.getenv("SPARK_MASTER"))
    spark.sparkContext.setLogLevel("WARN")
    try:
        card = train_model(
            spark, features_dir=args.features, models_dir=args.models, model_id=args.model_id,
            validation_start=args.validation_start, test_start=args.test_start,
            gap_hours=args.gap_hours, min_span_hours=args.min_span_hours, max_iter=args.max_iter,
            max_depth=args.max_depth, step_size=args.step_size, seed=args.seed, tune=args.tune,
            promotion_share=args.promotion_share, synthetic=args.synthetic,
            overwrite=args.overwrite)
        if args.database:
            register(card, uri=args.mongo_uri, database=args.database, scope=args.scope,
                     run_id=args.run_id, activate=not args.no_activate)
    except InsufficientHistory as error:
        print(f"cannot evaluate: {error}", file=sys.stderr)
        return 4
    finally:
        spark.stop()
    print(json.dumps({"model_id": card["model_id"], "promotion": card["promotion"],
                      "counts": card["counts"]}, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
