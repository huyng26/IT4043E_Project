"""Batch rebuild: frozen archive cutoff -> products -> validated Mongo generation.

    python -m streaming.quality_batch --archive-root <root> --cutoff-file <cutoff.json> \\
        --output-path <root>/batch --database urban_air_quality_quality \\
        --generation <name> --rule-version rules-v2

The cutoff document decides the dataset. ``python -m streaming.live_batch`` is the
same job restricted to live input. Experiment output only ever goes to an experiment
database and live output only to a live one.

Output: date-partitioned Parquet below
``<output-path>/<dataset>/<run>/<rule>/<generation>/`` and generation rows in MongoDB,
written by executors. The generation is validated and then made active with a
compare-and-swap; any failure leaves the previous generation active. Rerunning the
same command after a crash is safe.

Exit status: 0 active (or built, with --no-activate), 3 validated but another
generation became active first, 1 failed.
"""

import argparse
import json
import os
import sys
from collections.abc import Mapping
from functools import partial
from pathlib import Path
from typing import Any

from streaming.batch_input import BatchContext, check_name, input_manifest, load_cutoff
from streaming.products import RULE_VERSIONS


def build_frames(
    spark: Any, *, archive_root: str, cutoff: Mapping[str, Any], rule_version: str,
    context: BatchContext,
) -> dict[str, Any]:
    """All product DataFrames of one frozen input. ``facts`` and products are persisted."""
    from pyspark.storagelevel import StorageLevel

    from streaming import spark_products as sp

    raw = sp.read_archive(spark, archive_root, cutoff)
    facts = sp.decide(
        spark, raw, dataset=cutoff["dataset"], run_id=cutoff["run_id"], rule_version=rule_version
    ).persist(StorageLevel.MEMORY_AND_DISK)
    current = sp.current_pm25(facts)
    pm25 = sp.pm25_hourly(spark, current, context).persist(StorageLevel.MEMORY_AND_DISK)
    weather = sp.weather_products(facts).persist(StorageLevel.MEMORY_AND_DISK)
    return {
        "decisions": facts,
        "pm25_hourly": pm25,
        "weather": weather,
        "weather_variables": sp.weather_long(weather),
        "hourly_features": sp.hourly_features(spark, pm25, weather, context),
        "quality_summary": sp.quality_summary(spark, facts, current, context),
    }


# table -> text time column that its date partition comes from
_DATES = {
    "decisions": ("event_time", "kafka_hour"),
    "pm25_hourly": ("hour_start",),
    "weather": ("valid_time",),
    "weather_variables": ("valid_time",),
    "hourly_features": ("hour_start",),
    "quality_summary": ("hour",),
}


def write_parquet(frames: Mapping[str, Any], path: str) -> None:
    from pyspark.sql import functions as F

    for name, frame in frames.items():
        (
            frame.withColumn("date", F.substring(F.coalesce(*_DATES[name]), 1, 10))
            .repartition("date").write.mode("overwrite").partitionBy("date")
            .parquet(f"{path}/{name}")
        )


def save_plans(frames: Mapping[str, Any], path: str) -> None:
    """Write the formatted physical plan of every product (coursework evidence)."""
    explain = None
    parts = []
    for name, frame in frames.items():
        explain = explain or frame.sparkSession._jvm.PythonSQLUtils.explainString
        parts.append(f"=== {name} ===\n" + explain(frame._jdf.queryExecution(), "formatted"))
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("\n".join(parts), encoding="utf-8")


def output_directory(output_path: str, manifest: Mapping[str, Any], generation: str) -> str:
    """``<output-path>/<scope>/<run>/<rule>/<generation>``.

    ``output_path`` is a base root. A path that already ends with that suffix (the K3s
    Job used to pass one) is taken as it is, so the four parts are never appended twice.
    """
    parts = (manifest["scope"], manifest["run_id"], manifest["rule_version"], generation)
    root = output_path.rstrip("/")
    if tuple(root.split("/")[-4:]) == parts:
        return root
    return "/".join((root, *parts))


def rebuild_quality_views(
    spark: Any,
    *,
    archive_root: str,
    cutoff: Mapping[str, Any],
    output_path: str,
    mongo_uri: str,
    database: str,
    generation: str,
    rule_version: str,
    context: BatchContext | None = None,
    activate: bool = True,
    expected: str | None = None,
    explain_path: str | None = None,
) -> dict[str, Any]:
    """Build, validate and (optionally) activate one generation.

    ``expected`` overrides the generation that must still be active; by default it is
    the one that was active when the build started. Returns the generation document.
    Raises ``PublicationLost`` if it was built but another one won.
    """
    from database import MongoDB
    from database import products as store
    from streaming.spark_products import transport_counts

    context = context or BatchContext()
    check_name(generation, "generation")
    manifest = input_manifest(cutoff, context, rule_version=rule_version)
    store.check_product_database(database, manifest["scope"])
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    with MongoDB(mongo_uri, database) as repository:
        db = repository.db
        store.initialize_products(db, manifest["scope"])
        state = store.begin_generation(db, generation, manifest)
        if state["status"] != "validated":
            frames: dict[str, Any] = {}
            try:
                frames = build_frames(
                    spark, archive_root=archive_root, cutoff=cutoff, rule_version=rule_version,
                    context=context,
                )
                directory = output_directory(output_path, manifest, generation)
                if explain_path:
                    save_plans(frames, explain_path)
                write_parquet(frames, directory)
                counts = {
                    collection: _write_rows(frames[name], mongo_uri, database, collection, generation)
                    for name, collection in (
                        ("pm25_hourly", store.HOURLY), ("weather", store.WEATHER),
                        ("quality_summary", store.SUMMARIES))
                }
                transport = transport_counts(frames["decisions"])
                spark.createDataFrame(
                    [(json.dumps({"generation_id": generation, **manifest, "counts": counts,
                                  "transport": transport}, sort_keys=True),)], ["value"]
                ).coalesce(1).write.mode("overwrite").text(f"{directory}/manifest")
                store.validate_generation(db, state, counts, transport)
            except BaseException as error:
                store.fail_generation(db, state, f"{type(error).__name__}: {error}")
                raise
            finally:
                for name in ("decisions", "pm25_hourly", "weather"):
                    if name in frames:
                        frames[name].unpersist()
        if activate:
            store.activate_generation(
                db, generation,
                expected=expected if expected is not None else state["expected_previous"],
            )
        return db.batch_generations.find_one({"_id": generation})


def _write_rows(frame, uri, database, collection, generation) -> int:
    """Write from executors; only per-partition counts reach the driver."""
    from database.products import GenerationError, write_partition

    stats = frame.rdd.mapPartitions(partial(
        write_partition, uri=uri, database=database, collection=collection,
        generation_id=generation)).collect()
    if any(s["conflicts"] for s in stats):
        raise GenerationError(f"{collection} already holds different rows of {generation!r}")
    return sum(s["rows"] for s in stats)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Rebuild quality products from a frozen archive cutoff.")
    result.add_argument("--archive-root", required=True, help="local path or hdfs:// URI")
    result.add_argument("--cutoff-file", required=True, help="archive cutoff JSON, local to the driver")
    result.add_argument("--output-path", required=True, help="Parquet root, e.g. <root>/batch")
    result.add_argument("--database", required=True)
    result.add_argument("--generation", required=True, help="new unique generation name")
    result.add_argument("--rule-version", required=True, choices=RULE_VERSIONS)
    result.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"))
    result.add_argument("--catalog-file", help="frozen coverage catalog; without it coverage is null")
    result.add_argument("--mapping-file", help="frozen station-weather mappings")
    result.add_argument("--window-start", help="first hour of the expected-coverage window")
    result.add_argument("--window-end", help="end (exclusive) of that window")
    result.add_argument("--no-activate", action="store_true",
                        help="stop after validation, e.g. to compare rule versions first")
    result.add_argument("--expected-active",
                        help="generation that must be active (default: the one seen at start)")
    result.add_argument("--explain-path", help="save Spark plans to this local file")
    result.add_argument("--master", default=os.getenv("SPARK_MASTER"),
                        help="default: SPARK_MASTER, else spark-submit/spark-defaults")
    result.add_argument("--shuffle-partitions", type=int, help="default: spark-defaults")
    return result


def spark_session(name: str, master: str | None, shuffle_partitions: int | None = None) -> Any:
    """Set only what correctness needs; the cluster's spark-defaults decide the rest."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.speculation", "false")
    )
    if shuffle_partitions:
        builder = builder.config("spark.sql.shuffle.partitions", shuffle_partitions)
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()


def main(argv: list[str] | None = None, *, dataset: str | None = None) -> int:
    args = parser().parse_args(argv)
    cutoff = load_cutoff(args.cutoff_file)
    if dataset is not None and cutoff["dataset"] != dataset:
        raise ValueError(f"this job only accepts {dataset} input, got {cutoff['dataset']}")
    context = BatchContext.load(
        catalog_file=args.catalog_file, mapping_file=args.mapping_file,
        window_start=args.window_start, window_end=args.window_end,
    )
    from database.products import PublicationLost, check_product_database

    check_product_database(args.database, cutoff["dataset"])
    spark = spark_session(
        f"batch-{cutoff['run_id']}-{args.generation}", args.master, args.shuffle_partitions)
    spark.sparkContext.setLogLevel("WARN")
    try:
        result = rebuild_quality_views(
            spark, archive_root=args.archive_root, cutoff=cutoff, output_path=args.output_path,
            mongo_uri=args.mongo_uri, database=args.database, generation=args.generation,
            rule_version=args.rule_version, context=context, activate=not args.no_activate,
            expected=args.expected_active, explain_path=args.explain_path,
        )
    except PublicationLost as error:
        print(f"validated but not active: {error}", file=sys.stderr)
        return 3
    finally:
        spark.stop()
    print(json.dumps({k: result[k] for k in ("_id", "status", "counts", "transport")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
