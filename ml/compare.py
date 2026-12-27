"""Compare a newly trained model with the served one on the same hours; serve the better.

The new model's training run already compared it with persistence (``ml.train``). This
step answers the next question: is it better than the model that is serving now? Both
are scored on the new model's validation split, the newest hours the new model was not
fitted on. Each model is scored as it would serve: a card whose policy is persistence
is scored as persistence. The error is ``model_common_mae``, the mean absolute error on
the examples persistence can also score, so both sides see exactly the same rows.

The validation split is used, not test, so the test numbers in the new model card stay
an honest held-out result. The served model was fitted on older origins and never on
these hours.

    python -m ml.compare --features F --candidate MODELS/new --current MODELS/old \
        [--database D --scope live --run-id live]
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any

from ml import common


def pick(candidate_mae: float | None, current_mae: float | None) -> str:
    """``candidate`` or ``current``. A candidate that cannot be scored never replaces one that can.

    Ties go to the candidate: it was trained on more recent data.
    """
    if candidate_mae is None:
        return "current" if current_mae is not None else "candidate"
    if current_mae is None:
        return "candidate"
    return "candidate" if candidate_mae <= current_mae else "current"


def score(spark: Any, frame: Any, model_dir: str) -> dict[str, Any]:
    """Overall error of one model on ``frame``, scored the way its card says it serves."""
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    from ml.train import evaluate

    card = common.read_json(spark, f"{model_dir.rstrip('/')}/model_card.json")
    policy = card["promotion"]["serving_policy"]
    if policy == "model":
        scored = PipelineModel.load(f"{model_dir.rstrip('/')}/pipeline").transform(frame)
    else:
        scored = frame.withColumn("prediction", F.col("persistence"))
    overall = evaluate(scored)["overall_micro"]
    return {"model_id": card["model_id"], "serving_policy": policy,
            "mae": overall.get("model_common_mae"), "rmse": overall.get("model_common_rmse"),
            "examples": overall.get("common_n")}


def compare(spark: Any, *, features: str, candidate: str, current: str | None) -> dict[str, Any]:
    from pyspark.sql import functions as F

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    card = common.read_json(spark, f"{candidate.rstrip('/')}/model_card.json")
    window = card["split"]["validation"]
    low = common.epoch_of(window["origin_start"])
    high = common.epoch_of(window["origin_end_exclusive"])
    frame = (spark.read.parquet(f"{features.rstrip('/')}/features").drop("date")
             .where("target_available")
             .where((F.col("origin_epoch") >= low) & (F.col("origin_epoch") < high))
             .cache())
    try:
        result: dict[str, Any] = {
            "window": {"origin_start": window["origin_start"],
                       "origin_end_exclusive": window["origin_end_exclusive"]},
            "candidate": score(spark, frame, candidate),
            "current": None,
        }
        if current:
            try:
                result["current"] = score(spark, frame, current)
            except Exception as error:  # noqa: BLE001 - an old model that cannot read the new features
                result["current"] = {"model_dir": current, "mae": None,
                                     "error": f"{type(error).__name__}: {error}"[:500]}
    finally:
        frame.unpersist()
    current_mae = result["current"]["mae"] if result["current"] else None
    result["winner"] = pick(result["candidate"]["mae"], current_mae)
    return result


def activate(winner_id: str, *, uri: str, database: str, scope: str, run_id: str) -> None:
    from database import MongoDB
    from database import forecasts as store

    with MongoDB(uri, database) as repository:
        store.activate_model(repository.db, winner_id, scope=scope, run_id=run_id)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Serve the better of a new and the current model.")
    result.add_argument("--features", required=True, help="feature directory of the new model")
    result.add_argument("--candidate", required=True, help="<models root>/<new model_id>")
    result.add_argument("--current", default="", help="<models root>/<served model_id>, if any")
    result.add_argument("--database", help="activate the winner in this MongoDB database")
    result.add_argument("--scope", choices=("live", "experiment"), default="live")
    result.add_argument("--run-id", default="live")
    result.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"))
    result.add_argument("--master", help="default: SPARK_MASTER, else spark-defaults")
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    spark = common.spark_session("ml-compare", args.master or os.getenv("SPARK_MASTER"))
    spark.sparkContext.setLogLevel("WARN")
    try:
        result = compare(spark, features=args.features, candidate=args.candidate,
                         current=args.current or None)
    finally:
        spark.stop()
    if result["candidate"]["mae"] is None and result["current"] is None:
        print("the new model could not be scored and nothing is serving", file=sys.stderr)
    if args.database and result["winner"] == "candidate":
        activate(result["candidate"]["model_id"], uri=args.mongo_uri, database=args.database,
                 scope=args.scope, run_id=args.run_id)
    print(json.dumps({"event": "ml_compare", **result}, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
