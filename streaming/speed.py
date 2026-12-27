"""Distributed speed layer: Kafka -> decisions, facts and hourly products -> MongoDB.

One job, two scopes (``streaming.speed_core`` has the semantics)::

    # live: the four source topics; products for air_quality_raw and weather_raw
    python -m streaming.speed --scope live

    # one experiment run, drained once (a Job); wrapper v2 topics or legacy v1
    python -m streaming.speed --scope experiment --run-id <run> \\
        --topics quality_replay_noisy --rule-version rules-v2 --available-now

Each micro-batch (``foreachBatch``) runs three Spark stages. Executors write; the
driver only sees bounded metadata:

1. ``mapPartitions`` decides every record, registers each affected product key,
   writes the immutable facts and marks the changes applied; it emits one small
   metrics row per partition and one row per affected key (never the records);
2. ``reduceByKey`` merges the keys with the dirty-key retry list; ``mapPartitions``
   recomputes every key from its complete stored facts and publishes it if its
   dependency version did not move;
3. the driver advances the frontier, stores one ``speed_batches`` document and
   prints one JSON log line.

Checkpoints are separate from the archive's and the old ``streaming.spark`` job's:
``<root>/checkpoints/speed/<scope>/<run>/<version>``. A new checkpoint version is
used whenever the query changes; old checkpoints are left untouched.

Delivery is at-least-once; results are exactly-once because every write is
idempotent (immutable facts keyed by decision, guarded publication, frontiers as
maxima). Use one writer per scope/run.
"""

import argparse
import hashlib
import json
import os
import sys
from datetime import UTC, datetime
from functools import partial
from typing import Any

from streaming.products import LIVE_RUN_ID, RULE_VERSIONS
from streaming.quality.contracts_v2 import check_experiment_topics
from streaming.speed_core import (
    LIVE_TOPICS,
    SpeedConfig,
    finalize_batch,
    ingest_partition,
    is_key,
    is_metrics,
    key_pair,
    key_tuple,
    log_line,
    merge_ingest,
    merge_keys,
    metrics_of,
    oldest,
    recompute_partition,
)

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8"
# v1 was streaming.spark (projections only), v2 this query from the earliest offset, v3 the same
# query started after a batch cutoff (streaming.speed_skip), v4 after the second skip
# (2026-12-24). Bump it when the query changes or after a backlog skip.
LIVE_CHECKPOINT_VERSION = "v4"
EXPERIMENT_CHECKPOINT_VERSION = "v1"


def checkpoint_path(root: str, scope: str, run_id: str, topics: tuple[str, ...]) -> str:
    """``<root>/checkpoints/speed/<scope>/<run>/<version>``; experiments add a topic hash."""
    version = LIVE_CHECKPOINT_VERSION
    if scope == "experiment":
        digest = hashlib.sha256("|".join(sorted(topics)).encode()).hexdigest()[:8]
        version = f"{EXPERIMENT_CHECKPOINT_VERSION}-{digest}"
    return f"{root.rstrip('/')}/checkpoints/speed/{scope}/{run_id}/{version}"


def checkpoint_version(scope: str, topics: tuple[str, ...]) -> str:
    return checkpoint_path("", scope, "", topics).rsplit("/", 1)[-1]


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    result.add_argument("--scope", required=True, choices=("live", "experiment"))
    result.add_argument("--run-id", help="experiment run ID (live is always 'live')")
    result.add_argument("--topics", default=os.getenv("TOPICS"),
                        help="comma-separated; live default: all four source topics; "
                             "experiment: exact names from the experiment allowlist")
    result.add_argument("--rule-version", default=os.getenv("RULE_VERSION", "rules-v2"),
                        choices=RULE_VERSIONS)
    result.add_argument("--database", help="live: MONGO_DATABASE; experiment: QUALITY_MONGO_DATABASE")
    result.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"))
    result.add_argument("--bootstrap-servers",
                        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    result.add_argument("--checkpoint-root", default=None,
                        help="checkpoints go below <root>/checkpoints/speed (default: ARCHIVE_ROOT or 'data')")
    result.add_argument("--checkpoint",
                        help="explicit checkpoint path (overrides the layout and STREAMING_CHECKPOINT_LOCATION)")
    result.add_argument("--catalog-file", help="frozen coverage catalog; without it coverage is null")
    result.add_argument("--mapping-file", help="station-weather mappings (experiment catalog)")
    result.add_argument("--injector-version", help="recorded in experiment_runs; never read from labels")
    result.add_argument("--gap-epoch", action="append", default=[], metavar="TOPIC=LABEL",
                        help="same meaning as in streaming.archive: continue a topic as a new epoch")
    result.add_argument("--epoch", action="append", default=[], metavar="TOPIC=EPOCH",
                        help="use this topic epoch instead of asking Kafka (local runs, tests)")
    result.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[2]"))
    result.add_argument("--trigger-seconds", type=int, default=30)
    result.add_argument("--max-offsets-per-trigger", type=int, default=10000,
                        help="backpressure: lower it when duration_seconds approaches the trigger")
    result.add_argument("--dirty-limit", type=int, default=1000,
                        help="dirty keys retried at the start of each batch")
    result.add_argument("--starting-offsets", default="earliest",
                        help="earliest, latest or Kafka's JSON map; only for a new checkpoint")
    result.add_argument("--available-now", action="store_true", help="drain available input and exit")
    return result


def _pairs(values: list[str], what: str) -> dict[str, str]:
    result = {}
    for item in values:
        topic, sep, value = item.partition("=")
        if not sep or not topic or not value:
            raise ValueError(f"{what} must be TOPIC=VALUE: {item!r}")
        result[topic] = value
    return result


def validate_args(args: argparse.Namespace, environ: dict[str, str] | None = None) -> dict[str, Any]:
    """Refuse anything that could mix live and experiment data; return resolved settings."""
    from database.products import check_product_database

    environ = dict(os.environ if environ is None else environ)
    if args.scope == "live":
        if args.run_id not in (None, LIVE_RUN_ID):
            raise ValueError("the live scope has no run ID")
        run_id = LIVE_RUN_ID
        topics = tuple(t for t in (args.topics or ",".join(LIVE_TOPICS)).split(",") if t)
        unknown = set(topics) - set(LIVE_TOPICS)
        if unknown or not topics:
            raise ValueError(f"live topics must come from {LIVE_TOPICS}; got {sorted(unknown)}")
        database = args.database or environ.get("MONGO_DATABASE", "urban_air_quality")
        collector = environ.get("MONGO_COLLECTOR_DATABASE", database + "_collector")
        if database == collector:
            raise ValueError("Spark must write to the serving database, not collector state")
    else:
        run_id = (args.run_id or "").strip()
        if not run_id or "/" in run_id or run_id == LIVE_RUN_ID:
            raise ValueError("an experiment needs its own --run-id (a name without '/')")
        topics = check_experiment_topics([t for t in (args.topics or "").split(",") if t])
        database = args.database or environ.get("QUALITY_MONGO_DATABASE")
    check_product_database(database, args.scope, environ)
    if min(args.trigger_seconds, args.max_offsets_per_trigger, args.dirty_limit) < 1:
        raise ValueError("trigger-seconds, max-offsets-per-trigger and dirty-limit must be positive")
    checkpoint_root = args.checkpoint_root or environ.get("ARCHIVE_ROOT") or "data"
    live_checkpoint = checkpoint_path(checkpoint_root, "live", LIVE_RUN_ID, ())
    env_live_checkpoint = (environ.get("STREAMING_CHECKPOINT_LOCATION") or "").strip() or None
    if args.checkpoint:
        checkpoint = args.checkpoint
    elif args.scope == "live" and args.checkpoint_root is None and env_live_checkpoint:
        checkpoint = env_live_checkpoint
    else:
        checkpoint = checkpoint_path(checkpoint_root, args.scope, run_id, topics)
    if args.scope == "experiment" and (
        checkpoint in (live_checkpoint, env_live_checkpoint)
        or run_id not in checkpoint.split("/")
    ):
        raise ValueError("an experiment checkpoint must be its own and contain the run ID")
    return {"run_id": run_id, "topics": topics, "database": database, "checkpoint": checkpoint}


def build_config(args: argparse.Namespace, settings: dict[str, Any], epochs: dict[str, str]
                 ) -> SpeedConfig:
    from streaming.batch_input import BatchContext

    context = BatchContext.load(catalog_file=args.catalog_file, mapping_file=args.mapping_file)
    mapped: dict[str, str] = {}
    for row in sorted(context.mappings, key=lambda r: (r["station_id"], r["model"])):
        mapped.setdefault(row["station_id"], row["location_id"])
    return SpeedConfig(
        scope=args.scope, run_id=settings["run_id"], rule_version=args.rule_version,
        topics=settings["topics"], epochs=epochs,
        query="speed-live" if args.scope == "live" else f"speed-{settings['run_id']}",
        checkpoint_version=checkpoint_version(args.scope, settings["topics"]),
        mongo_uri=args.mongo_uri, database=settings["database"],
        catalog=None if context.catalog is None else tuple(context.catalog),
        catalog_version=context.catalog_version, station_weather=mapped,
        injector_version=args.injector_version, dirty_limit=args.dirty_limit,
    )


def prepare_database(config: SpeedConfig) -> None:
    """Create validators/indexes and the experiment's station catalog (idempotent)."""
    from database import MongoDB, speed
    from database import products as store

    with MongoDB(config.mongo_uri, config.database) as repository:
        if config.scope == "live":
            repository.initialize()
        else:
            repository.initialize_quality()
        store.initialize_products(repository.db, config.scope)
        speed.initialize_speed(repository.db, config.scope)
        if config.scope == "experiment":
            stations = {str(s["station_id"]) for s in config.catalog or ()}
            for station in sorted(stations | set(config.station_weather)):
                speed.register_station(repository.db, station, config.station_weather.get(station))


# --- Spark glue ----------------------------------------------------------------


def process_batch(batch: Any, batch_id: int, *, config: SpeedConfig,
                  current_epochs: Any = None, repository_factory: Any = None,
                  project: bool = True) -> dict[str, Any]:
    """One micro-batch; returns its metrics document. Raises if a stage fails.

    ``repository_factory(uri, database)`` opens a ``database.MongoDB``-like repository;
    it is pickled to executors (tests pass a file-backed fake).
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    from database import MongoDB, speed

    MongoDB = repository_factory or MongoDB  # noqa: N806 - the boundary class by default
    started = datetime.now(UTC)
    spark_context = batch.sparkSession.sparkContext
    spark_context.setJobGroup(f"{config.query}-{batch_id}", f"{config.query} batch {batch_id}")
    if current_epochs is not None and current_epochs() != dict(config.epochs):
        raise RuntimeError("a topic epoch changed; start a new checkpoint version deliberately")
    batch.persist(StorageLevel.MEMORY_AND_DISK)
    emitted = None
    try:
        with MongoDB(config.mongo_uri, config.database) as repository:
            dirty = speed.dirty_refs(repository.db, scope=config.scope, run_id=config.run_id,
                                     limit=config.dirty_limit)
        offsets = [
            {"topic": r["topic"], "partition": r["partition"],
             "first_offset": r["first_offset"], "last_offset": r["last_offset"]}
            for r in batch.groupBy("topic", "partition").agg(
                F.min("offset").alias("first_offset"), F.max("offset").alias("last_offset")
            ).collect()
        ]
        # Stage 1: executors decide and write; the action below runs it exactly once.
        emitted = batch.rdd.mapPartitions(partial(
            ingest_partition, config=config, repository_factory=MongoDB, project=project)
        ).persist(StorageLevel.MEMORY_AND_DISK)
        ingest = merge_ingest(emitted.filter(is_metrics).map(metrics_of).collect())
        # Stage 2: distinct keys (new and retried) are recomputed on executors.
        affected = emitted.filter(is_key).map(key_pair).reduceByKey(oldest)
        retried = spark_context.parallelize([(key_tuple(ref), None) for ref in dirty])
        pending = affected.union(retried).reduceByKey(oldest)
        recomputed = merge_keys(pending.mapPartitions(partial(
            recompute_partition, config=config, repository_factory=MongoDB)).collect())
        with MongoDB(config.mongo_uri, config.database) as repository:
            document = finalize_batch(
                repository.db, config, batch_id, ingest=ingest, keys=recomputed,
                affected=affected.count(), dirty_retried=len(dirty), offsets=offsets,
                started_at=started)
            _complete_control_state(repository, config, batch_id, offsets, ingest)
    finally:
        if emitted is not None:
            emitted.unpersist()
        batch.unpersist()
    print(log_line(document), flush=True)
    return document


def _complete_control_state(repository: Any, config: SpeedConfig, batch_id: int,
                            offsets: list[dict[str, Any]], ingest: dict[str, Any]) -> None:
    """Keep the control documents earlier jobs wrote (batch id, offsets, outcome counts)."""
    if config.scope == "live":
        repository.complete_stream_batch(config.query, batch_id, offsets)
    else:
        repository.complete_quality_batch(config.query, batch_id, offsets, {
            "decided": ingest["accepted"] + ingest["quarantined"],
            "redelivered": ingest["duplicates"], "rejected": ingest["rejected"],
            "other_run": ingest["other_run"]})


def spark_session(name: str, master: str | None) -> Any:
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.appName(name)
               .config("spark.sql.session.timeZone", "UTC").config("spark.speculation", "false"))
    if master:
        builder = builder.master(master)
    # The cluster image carries the Kafka connector (SPARK_KAFKA_PACKAGE is empty there).
    package = os.getenv("SPARK_KAFKA_PACKAGE", KAFKA_PACKAGE)
    if package:
        builder = builder.config("spark.jars.packages", package)
    return builder.getOrCreate()


def topic_epochs(spark: Any, args: argparse.Namespace, topics: tuple[str, ...]) -> tuple[Any, dict]:
    """Topic IDs as the archive records them, so frontiers and cutoffs compare equal."""
    fixed = _pairs(args.epoch, "--epoch")
    if fixed:
        missing = set(topics) - set(fixed)
        if missing:
            raise ValueError(f"--epoch is missing for {sorted(missing)}")
        return None, {t: fixed[t] for t in topics}
    from streaming.archive import kafka_topics

    gaps = _pairs(args.gap_epoch, "--gap-epoch")

    def current() -> dict[str, str]:
        found = kafka_topics(spark, args.bootstrap_servers, topics, gaps)
        return {topic: info["epoch"] for topic, info in found.items()}

    return current, current()


def main(argv: list[str] | None = None) -> int:
    from dotenv import load_dotenv

    load_dotenv()
    args = parser().parse_args(argv)
    settings = validate_args(args)
    spark = spark_session(f"speed-{args.scope}-{settings['run_id']}", args.master)
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        current, epochs = topic_epochs(spark, args, settings["topics"])
        config = build_config(args, settings, epochs)
        prepare_database(config)
        print(json.dumps({
            "event": "speed_start", "scope": config.scope, "run_id": config.run_id,
            "topics": list(config.topics), "rule_version": config.rule_version,
            "checkpoint": settings["checkpoint"], "epochs": dict(epochs),
            "trigger_seconds": args.trigger_seconds,
            "max_offsets_per_trigger": args.max_offsets_per_trigger,
            "catalog_version": config.catalog_version,
        }, sort_keys=True), flush=True)
        events = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", ",".join(config.topics))
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
            .load()
        )
        writer = (
            events.select("topic", "partition", "offset", "timestamp", "key", "value")
            .writeStream.queryName(config.query)
            .option("checkpointLocation", settings["checkpoint"])
            .foreachBatch(partial(process_batch, config=config, current_epochs=current))
        )
        writer = (writer.trigger(availableNow=True) if args.available_now
                  else writer.trigger(processingTime=f"{args.trigger_seconds} seconds"))
        query = writer.start()
        query.awaitTermination()
        return 0
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
