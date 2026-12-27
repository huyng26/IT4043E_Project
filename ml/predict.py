"""Inference: features for one origin, predictions for horizons 1-24, MongoDB (P7.5).

    python -m ml.predict --products <batch generation dir> --mapping-file <mapping.json> \\
        --model-path <models root>/<model_id> [--origin latest|ISO] \\
        [--database urban_air_quality --scope live --run-id live]

The features come from the same ``ml.features.build_features`` plan as training, with
labels switched off, so a feature means the same thing in both. ``--origin latest`` is
the hour after the newest hour that has a PM2.5 product row. What is served follows the
model card: the learned model when it was promoted, otherwise the persistence baseline,
labeled ``persistence:<model_id>``. A station without usable PM2.5 history gets an
explicit ``unavailable`` row with a null prediction instead of a guess.
"""

import argparse
import json
import os
import sys
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml import common
from ml.common import HOUR
from ml.features import (
    OriginSpec,
    apply_pm25_source,
    build_features,
    dimensions,
    generation_info,
    read_products,
)
from ml.quality_features import epoch
from ml.train import non_negative
from streaming.batch_input import BatchContext

MIN_COVERAGE_24H = 0.5


def latest_origin(pm25: DataFrame) -> int:
    """The instant after the newest product hour (that hour has just ended)."""
    newest = pm25.agg(F.max(epoch("hour_start"))).first()[0]
    if newest is None:
        raise ValueError("the products hold no PM2.5 hour")
    return int(newest) + HOUR


def quality_status(row: dict[str, Any], policy: str) -> str:
    """``unavailable`` without any PM2.5 history, ``degraded`` when the input is thin."""
    if row["pm25_cov_24h"] in (None, 0.0):
        return "unavailable"
    if policy == "persistence" and row["persistence"] is None:
        return "unavailable"
    if row["pm25_last_missing"] == 1.0 or row["pm25_cov_24h"] < MIN_COVERAGE_24H:
        return "degraded"
    return "ok"


def forecast_rows(
    spark: SparkSession, *, products: str, context: BatchContext, card: dict[str, Any],
    origin: str | None = None, weather_model: str | None = None,
    produced_at: datetime | None = None, model_path: str | None = None,
) -> list[dict[str, Any]]:
    """Predictions of every station for one origin, as plain rows (ISO text times)."""
    from database.forecasts import served_label
    from pyspark.ml import PipelineModel

    from ml.features import configure

    configure(spark)
    weather_model = weather_model or None
    policy = card["promotion"]["serving_policy"]
    # Predict only for the kind of series the model was trained on.
    source = ((card.get("feature_manifest") or {}).get("inputs") or {}).get("pm25_source")
    if origin in (None, "", "latest"):
        start = latest_origin(
            apply_pm25_source(spark, read_products(spark, products)[0], context, source)[0])
    else:
        start = common.whole_hour(common.epoch_of(origin), "origin")
    spec = OriginSpec(start, start + HOUR)
    pm25, weather = read_products(spark, products, spec)
    pm25, context = apply_pm25_source(spark, pm25, context, source)
    empty = pm25.where(F.lit(False))
    _, examples = build_features(pm25, weather, dimensions(spark, context, weather_model), spec,
                                 targets=empty)
    if policy == "model":
        pipeline_dir = (f"{model_path.rstrip('/')}/pipeline" if model_path
                        else card["artifact_path"])
        examples = non_negative(PipelineModel.load(pipeline_dir).transform(examples))
    else:
        examples = examples.withColumn("prediction", F.col("persistence"))
    selected = examples.select("station_id", "origin", "horizon", "valid_time", "prediction",
                               "persistence", "pm25_cov_24h", "pm25_last_missing").collect()
    generation = generation_info(spark, products)
    produced = (produced_at or datetime.now(UTC)).isoformat(timespec="microseconds")
    label = served_label(card["model_id"], policy)
    rows = []
    for r in selected:
        row = r.asDict()
        status = quality_status(row, policy)
        rows.append({
            "station_id": row["station_id"], "origin": row["origin"],
            "horizon_hours": int(row["horizon"]), "model_id": label,
            "trained_model_id": card["model_id"], "serving_policy": policy,
            "prediction_ug_m3": None if status == "unavailable" else row["prediction"],
            "valid_time": row["valid_time"], "input_cutoff": row["origin"],
            "produced_at": produced, "quality_status": status,
            "feature_version": card["feature_version"],
            "input_generation": (generation or {}).get("generation_id"),
        })
    return sorted(rows, key=lambda r: (r["station_id"], r["horizon_hours"]))


def publish(rows: list[dict[str, Any]], *, uri: str, database: str, scope: str, run_id: str) -> int:
    from database import MongoDB
    from database import forecasts as store

    with MongoDB(uri, database) as repository:
        store.initialize_forecasts(repository.db, scope)
        return store.write_predictions(repository.db, rows, scope=scope, run_id=run_id)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Write 1-24 h PM2.5 forecasts for one origin.")
    result.add_argument("--products", required=True, help="batch generation directory")
    result.add_argument("--mapping-file", required=True)
    result.add_argument("--catalog-file")
    result.add_argument("--weather-model")
    result.add_argument("--model-path", required=True, help="<models root>/<model_id>")
    result.add_argument("--origin", default="latest", help="'latest' or a whole-hour ISO time")
    result.add_argument("--database", help="MongoDB database to write to (omit to only print)")
    result.add_argument("--scope", choices=("live", "experiment"), default="live")
    result.add_argument("--run-id", default="live")
    result.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"))
    result.add_argument("--output-json", help="also write the rows to this file")
    result.add_argument("--master", help="default: SPARK_MASTER, else spark-defaults")
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    spark = common.spark_session("ml-predict", args.master or os.getenv("SPARK_MASTER"))
    spark.sparkContext.setLogLevel("WARN")
    try:
        context = common.load_context(
            spark, catalog_file=args.catalog_file or None, mapping_file=args.mapping_file)
        card = common.read_json(spark, f"{args.model_path.rstrip('/')}/model_card.json")
        rows = forecast_rows(spark, products=args.products, context=context, card=card,
                             origin=args.origin, weather_model=args.weather_model or None,
                             model_path=args.model_path)
        written = (publish(rows, uri=args.mongo_uri, database=args.database, scope=args.scope,
                           run_id=args.run_id) if args.database else 0)
        if args.output_json:
            common.write_json(spark, args.output_json, rows)
    finally:
        spark.stop()
    print(json.dumps({"model_id": card["model_id"], "serving_policy": card["promotion"]["serving_policy"],
                      "rows": len(rows), "written": written,
                      "origin": rows[0]["origin"] if rows else None}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
