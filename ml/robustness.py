"""Noise robustness of a fixed model (P7.4).

    python -m ml.robustness --model <models root>/<model_id> --reference <normal features dir> \\
        --condition normal=<dir> --condition noisy_untreated=<dir> \\
        --condition noisy_preprocessed=<dir> [--output <model>/robustness.json]

The model is fitted once on normal features and never refitted. Each *condition* is a
feature version (``ml.features``) built from another experiment run's products with
``--targets-products`` pointing at the normal run, so the labels are the same untouched
normal-reference values. The cohort is the reference's labelled **test** examples
(origin range from the model's ``split.json``); a condition is scored on exactly those
keys ``(station, origin, horizon)``.

Per condition the report gives prediction availability over the whole reference cohort
(a row the noisy pipeline lost is an inference failure, not a skipped case), error on
the condition's own available cohort, and error on the common cohort that every
condition can score, with persistence on the same rows. Dropping damaged cases to look
better is therefore visible. ``noisy_untreated`` exists only where the minimal
untreated adapter produced features; a missing condition is listed, not invented.
"""

import argparse
import json
import sys
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml import common
from ml.train import non_negative

EXPECTED_CONDITIONS = ("normal", "noisy_untreated", "noisy_preprocessed")
KEY = ["station_id", "origin_epoch", "horizon"]
SCHEMA = "robustness-v1"


def _stats(prefix: str, error: Any, flag: Any) -> list[Any]:
    """n, MAE and RMSE of ``error`` over the rows where ``flag`` holds."""
    return [
        F.count(F.when(flag, error)).alias(f"{prefix}_n"),
        F.avg(F.when(flag, F.abs(error))).alias(f"{prefix}_mae"),
        F.sqrt(F.avg(F.when(flag, error * error))).alias(f"{prefix}_rmse"),
    ]


def cohort(spark: SparkSession, *, model: Any, plan_text: dict[str, Any], reference: str,
           conditions: dict[str, str]) -> DataFrame:
    """The reference test cohort with each condition's prediction and persistence beside it."""
    window = plan_text["test"]
    low = common.epoch_of(window["origin_start"])
    high = common.epoch_of(window["origin_end_exclusive"])

    def read(directory: str) -> DataFrame:
        frame = spark.read.parquet(f"{directory.rstrip('/')}/features")
        return frame.where((F.col("origin_epoch") >= low) & (F.col("origin_epoch") < high))

    frame = (read(reference).where("target_available")
             .select(*KEY, "target").withColumn("horizon", F.col("horizon").cast("double")))
    for name, directory in conditions.items():
        scored = non_negative(model.transform(read(directory))).select(
            *KEY,
            F.when(F.col("pm25_cov_24h") > 0, F.col("prediction")).alias(f"p_{name}"),
            F.col("persistence").alias(f"b_{name}"))
        frame = frame.join(scored.hint("merge"), KEY, "left")
    return frame


def evaluate_conditions(frame: DataFrame, names: list[str]) -> dict[str, Any]:
    everything = F.col("target").isNotNull()
    in_common = F.lit(True)
    for name in names:
        in_common = in_common & F.col(f"p_{name}").isNotNull()
    aggregates: list[Any] = [F.count("*").alias("cohort_targets"),
                             F.count(F.when(in_common, 1)).alias("common_n")]
    for name in names:
        p, b = F.col(f"p_{name}") - F.col("target"), F.col(f"b_{name}") - F.col("target")
        available = F.col(f"p_{name}").isNotNull()
        aggregates += [F.count(F.when(available, 1)).alias(f"{name}_available")]
        aggregates += _stats(f"{name}_own_model", p, everything & available)
        aggregates += _stats(f"{name}_own_persistence", b, everything & F.col(f"b_{name}").isNotNull())
        aggregates += _stats(f"{name}_common_model", p, everything & in_common)
        aggregates += _stats(f"{name}_common_persistence", b, everything & in_common)
    row = frame.agg(*aggregates).first().asDict()
    total = row["cohort_targets"]

    def clean(value: Any) -> Any:
        return None if isinstance(value, float) and value != value else value

    def pick(name: str, kind: str) -> dict[str, Any]:
        return {"n": row[f"{name}_{kind}_n"], "mae": clean(row[f"{name}_{kind}_mae"]),
                "rmse": clean(row[f"{name}_{kind}_rmse"])}

    result = {}
    for name in names:
        result[name] = {
            "predictions_available": row[f"{name}_available"],
            "coverage_of_reference_cohort": row[f"{name}_available"] / total if total else None,
            "inference_failures": total - row[f"{name}_available"],
            "own_cohort": {"model": pick(name, "own_model"),
                           "persistence": pick(name, "own_persistence")},
            "common_cohort": {"model": pick(name, "common_model"),
                              "persistence": pick(name, "common_persistence")},
        }
    return {"cohort_targets": total, "common_cohort_size": row["common_n"], "conditions": result}


def run(spark: SparkSession, *, model_dir: str, reference: str, conditions: dict[str, str],
        output: str | None = None) -> dict[str, Any]:
    from pyspark.ml import PipelineModel
    from pyspark.storagelevel import StorageLevel

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    base = model_dir.rstrip("/")
    card = common.read_json(spark, f"{base}/model_card.json")
    split = common.read_json(spark, f"{base}/split.json")
    model = PipelineModel.load(f"{base}/pipeline")
    names = list(conditions)
    frame = cohort(spark, model=model, plan_text=split, reference=reference,
                   conditions=conditions).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        overall = evaluate_conditions(frame, names)
        per_horizon = {}
        for horizon in sorted(r[0] for r in frame.select("horizon").distinct().collect()):
            per_horizon[str(int(horizon))] = evaluate_conditions(
                frame.where(F.col("horizon") == horizon), names)["conditions"]
    finally:
        frame.unpersist()
    document = {
        "schema": SCHEMA, "model_id": card["model_id"], "synthetic": card.get("synthetic", False),
        "model_is_fixed": "fitted on normal features only; never refitted per condition",
        "reference_features": reference, "split": "test", "origin_range": split["test"],
        "features": conditions,
        "not_evaluated": [c for c in EXPECTED_CONDITIONS if c not in conditions],
        **overall, "per_horizon": per_horizon,
        "notes": ["labels are the untouched normal-reference values for every condition",
                  "own_cohort drops rows a condition lost; use coverage and common_cohort "
                  "to judge, never own_cohort alone"],
    }
    common.write_json(spark, output or f"{base}/robustness.json", document)
    return document


def parse_conditions(items: list[str]) -> dict[str, str]:
    result: dict[str, str] = {}
    for item in items:
        name, _, path = item.partition("=")
        if not name or not path or name in result:
            raise ValueError("--condition must be NAME=FEATURES_DIR, each name once")
        result[name] = path
    return result


def main(argv: list[str] | None = None) -> int:
    import os

    result = argparse.ArgumentParser(description="Score a fixed model on normal and noisy features.")
    result.add_argument("--model", required=True, help="<models root>/<model_id>")
    result.add_argument("--reference", required=True, help="normal features directory (labels)")
    result.add_argument("--condition", action="append", required=True, metavar="NAME=DIR")
    result.add_argument("--output")
    result.add_argument("--master")
    args = result.parse_args(argv)
    spark = common.spark_session("ml-robustness", args.master or os.getenv("SPARK_MASTER"))
    spark.sparkContext.setLogLevel("WARN")
    try:
        document = run(spark, model_dir=args.model, reference=args.reference,
                       conditions=parse_conditions(args.condition), output=args.output)
    finally:
        spark.stop()
    print(json.dumps({"model_id": document["model_id"], "cohort_targets": document["cohort_targets"],
                      "common_cohort_size": document["common_cohort_size"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
