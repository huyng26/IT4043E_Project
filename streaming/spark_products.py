"""Distributed version of ``streaming.products`` on the Spark DataFrame API.

Parsing and the shared rules run once, in one ``mapPartitions`` stage. Everything
after that is native Spark: window functions (revision selection, rolling statistics
and warnings), conditional and higher-order aggregation, explode/pivot of weather
variables, broadcast joins of small dimensions and a sort-merge join of the two fact
tables. ``tests/test_batch_spark.py`` checks the results against the plain-Python
reference.

Event times stay fixed-width UTC text until they are stored, so ordering is exact
and does not depend on the JVM or Python time zone.
"""

from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from datetime import timedelta
from functools import partial
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from streaming.batch_input import BatchContext, InputError
from streaming.products import (
    IDENTITY_FIELDS,
    decide_record,
    fact_from_decision,
    order_text,
    transport_label,
)
from streaming.quality.coverage import SUPPORTED_CADENCE_SECONDS
from streaming.quality.rules_v2 import WEATHER_UNITS
from streaming.quality.warnings import validate_warning_config

ID = list(IDENTITY_FIELDS)
PARTITION = ID[:3]
TEXT_TIME = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'+00:00'"
TEXT_HOUR = "yyyy-MM-dd'T'HH:00:00.000000'+00:00'"
HOUR = 3600

_S, _L, _D, _B = T.StringType(), T.LongType(), T.DoubleType(), T.BooleanType()
_STRINGS = T.ArrayType(_S)


def _struct(**fields: T.DataType) -> T.StructType:
    return T.StructType([T.StructField(name, kind) for name, kind in fields.items()])


VARIABLES = T.ArrayType(_struct(name=_S, value=_D, unit=_S, usable=_B, flags=_STRINGS))
FACT_SCHEMA = _struct(
    topic=_S, topic_epoch=_S, partition=T.IntegerType(), offset=_L, kafka_hour=_S,
    outcome=_S, reason=_S, delivery_id=_S, payload_sha256=_S,
    domain=_S, disposition=_S, quarantine_reason=_S, usable=_B,
    quality_flags=_STRINGS, repair_actions=_STRINGS,
    event_id=_S, revision_hash=_S, event_time=_S, collected_at=_S, ingested_at=_S,
    station_id=_S, sensor_id=_S, value=_D, hourly=_B,
    location_id=_S, model=_S, vintage_id=_S, available_at=_S, issue_time=_S,
    variables=VARIABLES,
)


# --- Archive -> decided facts ------------------------------------------------


def file_sha256(spark: SparkSession, path: str) -> str:
    """Hash a file of any Hadoop filesystem, streaming, inside the JVM."""
    jvm = spark.sparkContext._jvm
    location = jvm.org.apache.hadoop.fs.Path(path)
    stream = location.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).open(location)
    try:
        return jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream)
    finally:
        stream.close()


def read_archive(
    spark: SparkSession, archive_root: str, cutoff: Mapping[str, Any]
) -> DataFrame:
    """Unique raw records at or below the cutoff; raise if the archive disagrees.

    Checks file checksums and record counts, record scope and value checksums, that
    copies of one broker record are identical, and that every offset range of the
    cutoff is complete.
    """
    root = archive_root.rstrip("/")
    for entry in cutoff["files"]:
        if file_sha256(spark, f"{root}/{entry['path']}") != entry["sha256"]:
            raise InputError(f"checksum mismatch: {entry['path']}")
    raw = spark.read.parquet(*(f"{root}/{e['path']}" for e in cutoff["files"])).select(
        "dataset", "run_id", *ID, "value", "kafka_timestamp", "value_sha256",
        F.input_file_name().alias("file"),
    )
    files = {
        row["file"]: row for row in raw.groupBy("file").agg(
            F.count("*").alias("n"),
            F.sum(F.when(
                (F.col("dataset") != cutoff["dataset"]) | (F.col("run_id") != cutoff["run_id"]), 1
            ).otherwise(0)).alias("foreign"),
            F.sum(F.when(
                ~F.sha2("value", 256).eqNullSafe(F.col("value_sha256")), 1
            ).otherwise(0)).alias("corrupt"),
        ).collect()
    }
    for entry in cutoff["files"]:
        row = next((r for f, r in files.items() if f.endswith("/" + entry["path"])), None)
        if (0 if row is None else row["n"]) != entry["record_count"]:
            raise InputError(f"record count mismatch: {entry['path']}")
        if row is not None and (row["foreign"] or row["corrupt"]):
            raise InputError(f"records of another scope or with a bad checksum: {entry['path']}")

    ranges = spark.createDataFrame(
        [(c["topic"], c["topic_epoch"], c["partition"], c["start_offset"], c["end_offset"])
         for c in cutoff["cutoff"]],
        _struct(topic=_S, topic_epoch=_S, partition=T.IntegerType(), start_offset=_L,
                end_offset=_L),
    )
    bounded = raw.join(F.broadcast(ranges), PARTITION).where(
        F.col("offset").between(F.col("start_offset"), F.col("end_offset"))
    )
    digest = F.coalesce("value_sha256", F.lit(""))
    found = {
        tuple(row[f] for f in PARTITION): row
        for row in bounded.groupBy(*ID)
        .agg((F.min(digest) != F.max(digest)).alias("conflict"))
        .groupBy(*PARTITION)
        .agg(F.count("*").alias("n"), F.max("conflict").alias("conflict"))
        .collect()
    }
    for entry in cutoff["cutoff"]:
        key = tuple(entry[f] for f in PARTITION)
        row = found.get(key)
        if row is None or row["n"] != entry["end_offset"] - entry["start_offset"] + 1:
            raise InputError(f"archive files do not contain the whole cutoff range of {key}")
        if row["conflict"]:
            raise InputError(f"copies of one broker record differ in {key}")
    return bounded.dropDuplicates(ID).select(
        *ID, "value", F.date_format("kafka_timestamp", TEXT_HOUR).alias("kafka_hour")
    )


def _decide_partition(rows: Iterable[Any], *, dataset: str, run_id: str, rule_version: str
                      ) -> Iterator[tuple]:
    names = FACT_SCHEMA.names
    for row in rows:
        result = decide_record(
            row["topic"], None if row["value"] is None else bytes(row["value"]),
            dataset=dataset, run_id=run_id, rule_version=rule_version,
        )
        fact = {f: row[f] for f in (*ID, "kafka_hour")}
        fact.update({f: result[f] for f in ("outcome", "reason", "delivery_id", "payload_sha256")})
        if result["decision"] is not None:
            fact.update(fact_from_decision(result["decision"]))
        if "variables" in fact:
            fact["variables"] = [tuple(v[f] for f in VARIABLES.elementType.names)
                                 for v in fact["variables"]]
        yield tuple(fact.get(name) for name in names)


def decide(spark: SparkSession, raw: DataFrame, *, dataset: str, run_id: str, rule_version: str
           ) -> DataFrame:
    """Parse every raw record and apply the shared rules, in one Python stage."""
    facts = spark.createDataFrame(
        raw.rdd.mapPartitions(partial(
            _decide_partition, dataset=dataset, run_id=run_id, rule_version=rule_version)),
        FACT_SCHEMA, verifySchema=False,
    )
    if dataset != "experiment":
        return facts
    # A republished delivery is decided once; the lowest broker position wins.
    is_delivery = (F.col("outcome") == "decision") & F.col("delivery_id").isNotNull()
    delivery = Window.partitionBy(
        F.when(is_delivery, F.struct(F.lit("delivery").alias("kind"), F.col("delivery_id").alias("id")))
        .otherwise(F.struct(F.lit("record").alias("kind"), F.concat_ws("|", *ID).alias("id")))
    ).orderBy(*ID)
    repeated = is_delivery & (F.col("position") > 1)
    same = F.col("payload_sha256") == F.col("first_sha256")
    return (
        facts.withColumn("position", F.row_number().over(delivery))
        .withColumn("first_sha256", F.first("payload_sha256").over(delivery))
        .withColumn("reason", F.when(repeated & ~same, "conflicting_redelivery")
                    .when(repeated, None).otherwise(F.col("reason")))
        .withColumn("outcome", F.when(repeated & same, "redelivered")
                    .when(repeated, "rejected").otherwise(F.col("outcome")))
        .drop("position", "first_sha256")
    )


def transport_counts(facts: DataFrame) -> dict[str, int]:
    counts: Counter = Counter()
    for row in facts.groupBy("outcome", "reason").count().collect():
        counts[transport_label(row["outcome"], row["reason"])] += row["count"]
    counts["records"] = sum(counts.values())
    return dict(sorted(counts.items()))


# --- PM2.5 ---------------------------------------------------------------------


def accepted(facts: DataFrame, domain: str) -> DataFrame:
    return facts.where(
        (F.col("outcome") == "decision") & (F.col("domain") == domain)
        & (F.col("disposition") == "accepted")
    )


def current_pm25(facts: DataFrame) -> DataFrame:
    """Winning revision per observation, usable or not (``select_current_v2`` order)."""
    newest = Window.partitionBy("event_id").orderBy(
        F.desc("collected_at"), F.desc("revision_hash"), F.desc("ingested_at")
    )
    return (
        accepted(facts, "pm25").withColumn("rank", F.row_number().over(newest))
        .where("rank = 1").drop("rank")
    )


def _epoch(column: str):
    return F.unix_timestamp(F.to_timestamp(column))


def _median(values: str) -> str:
    return (f"IF(size({values}) % 2 = 1, "
            f"element_at({values}, CAST(size({values}) DIV 2 + 1 AS INT)), "
            f"(element_at({values}, CAST(size({values}) DIV 2 AS INT)) + "
            f"element_at({values}, CAST(size({values}) DIV 2 + 1 AS INT))) / 2)")


def pm25_warnings(current: DataFrame) -> DataFrame:
    """warnings-v1 spike/flatline per observation (``event_id``, ``warning``).

    A rolling window collects each sensor's prior usable readings; only those captured
    no later than the current reading count.
    """
    c = validate_warning_config(None)
    run = c["flatline_length"] - 1
    prior = (
        Window.partitionBy("station_id", "sensor_id").orderBy("epoch")
        .rangeBetween(-c["max_lookback_hours"] * HOUR, -1)
    )
    return (
        current.where("usable").withColumn("epoch", _epoch("event_time"))
        .select("event_id", "epoch", "collected_at", "value", F.sort_array(F.collect_list(
            F.struct("epoch", "collected_at", "value")).over(prior)).alias("seen"))
        .withColumn("seen", F.expr("filter(seen, p -> p.collected_at <= collected_at)"))
        .withColumn("seen", F.expr(
            f"slice(seen, greatest(size(seen) - {c['window'] - 1}, 1), {c['window']})"))
        .where(F.size("seen") >= c["min_history"])
        .withColumn("vals", F.expr("array_sort(transform(seen, p -> p.value))"))
        .withColumn("median", F.expr(_median("vals")))
        .withColumn("vals", F.expr("array_sort(transform(vals, v -> abs(v - median)))"))
        .withColumn("mad", F.expr(_median("vals")))
        .withColumn("score", F.expr(
            f"abs(value - median) / greatest(1.4826D * mad, {float(c['min_scale'])}D)"))
        .withColumn("run", F.expr(f"slice(seen, greatest(size(seen) - {run - 1}, 1), {run})"))
        .withColumn("warning", F.expr(
            f"CASE WHEN score > {float(c['spike_threshold'])}D THEN 'spike' "
            f"WHEN size(run) = {run} AND run[0].epoch = epoch - {run * HOUR} AND "
            f"forall(run, p -> abs(p.value - value) <= {float(c['flatline_tolerance'])}D) "
            "THEN 'flatline' END"))
        .where("warning IS NOT NULL")
        .select("event_id", "warning")
    )


def _catalog_dimension(spark: SparkSession, context: BatchContext) -> DataFrame:
    """One small row per station: its sensors with a known hourly cadence."""
    stations: dict[str, list[tuple]] = {}
    for sensor in context.catalog or ():
        known = stations.setdefault(sensor["station_id"], [])
        if sensor["expected_period_seconds"] == SUPPORTED_CADENCE_SECONDS:
            known.append((sensor["sensor_id"], *(
                None if sensor[f] is None else order_text(sensor[f])
                for f in ("active_from", "active_to"))))
    return spark.createDataFrame(
        sorted(stations.items()),
        _struct(station_id=_S, sensors=T.ArrayType(_struct(
            sensor_id=_S, active_from=_S, active_to=_S))),
    )


def pm25_hourly(spark: SparkSession, current: DataFrame, context: BatchContext) -> DataFrame:
    """Station-hour products, including explicit null rows for unusable hours."""
    rows = (
        current.where("hourly").join(pm25_warnings(current), "event_id", "left")
        .groupBy("station_id", F.col("event_time").alias("hour_start"))
        .agg(
            F.count("*").alias("observation_count"),
            F.sum(F.when(F.col("usable"), 1).otherwise(0)).alias("usable_count"),
            # Sorted so the floating-point sum never depends on partition order.
            F.sort_array(F.collect_list(F.when(F.col("usable"), F.col("value")))).alias("vals"),
            F.collect_set(F.when(F.col("usable"), F.col("sensor_id"))).alias("usable_sensors"),
            F.sort_array(F.array_distinct(F.flatten(F.collect_list("quality_flags"))))
            .alias("quality_flags"),
            F.sort_array(F.collect_set("warning")).alias("warnings"),
        )
        .withColumn("usable", F.col("usable_count") > 0)
        .withColumn("value_ug_m3", F.when(F.col("usable"), F.expr(
            "aggregate(vals, 0D, (total, v) -> total + v / usable_count)")))
        .withColumn("flag_text", F.concat_ws(",", "quality_flags"))
        .withColumn("reason", F.when(~F.col("usable"), F.when(
            F.col("flag_text") != "", F.col("flag_text")).otherwise(F.lit("no_observation"))))
        .withColumn("key", F.concat_ws("|", F.lit("pm25"), "station_id", "hour_start"))
    )
    if context.catalog is None:
        rows = rows.withColumn("coverage", F.lit(None).cast("double")).withColumn(
            "coverage_reason", F.lit("catalog_not_provided"))
    else:
        rows = (
            rows.join(F.broadcast(_catalog_dimension(spark, context)), "station_id", "left")
            .withColumn("hour_end", F.date_format(
                F.to_timestamp("hour_start") + F.expr("INTERVAL 1 HOUR"), TEXT_TIME))
            .withColumn("expected", F.expr(
                "transform(filter(sensors, s -> "
                "(s.active_from IS NULL OR s.active_from <= hour_start) AND "
                "(s.active_to IS NULL OR hour_end <= s.active_to)), s -> s.sensor_id)"))
            .withColumn("coverage_reason", F.expr(
                "CASE WHEN sensors IS NULL THEN 'station_not_in_catalog' "
                "WHEN size(sensors) = 0 THEN 'cadence_unknown' "
                "WHEN size(expected) = 0 THEN 'no_expected_sensor' END"))
            .withColumn("coverage", F.expr(
                "IF(coverage_reason IS NULL, "
                "size(array_intersect(expected, usable_sensors)) / size(expected), NULL)"))
        )
    return rows.select(
        "key", "station_id", "hour_start", "value_ug_m3", "usable", "reason", "coverage",
        "coverage_reason", "observation_count", "usable_count", "quality_flags", "warnings",
    )


# --- Weather -------------------------------------------------------------------


def weather_products(facts: DataFrame) -> DataFrame:
    """One row per location/model/valid time with every vintage, newest first."""
    newest = Window.partitionBy("vintage_id").orderBy(
        F.desc("collected_at"), F.desc("ingested_at"))
    vintage = F.struct(
        F.concat_ws("|", "available_at", "collected_at", "revision_hash").alias("vintage_order"),
        "vintage_id", "available_at", "collected_at", "issue_time", "variables",
    )
    return (
        accepted(facts, "weather").withColumn("rank", F.row_number().over(newest))
        .where("rank = 1")
        .groupBy("location_id", "model", F.col("event_time").alias("valid_time"))
        .agg(F.sort_array(F.collect_list(vintage), asc=False).alias("vintages"))
        .select(
            F.concat_ws("|", F.lit("weather"), "location_id", "model", "valid_time").alias("key"),
            "location_id", "model", "valid_time", "vintages",
        )
    )


def weather_long(weather: DataFrame) -> DataFrame:
    """Unpivot the current vintage: one row per variable."""
    return weather.select(
        "key", "location_id", "model", "valid_time",
        F.col("vintages")[0]["available_at"].alias("available_at"),
        F.explode(F.col("vintages")[0]["variables"]).alias("v"),
    ).select("key", "location_id", "model", "valid_time", "available_at", "v.*")


def weather_wide(weather: DataFrame) -> DataFrame:
    """Pivot usable variables into one column each."""
    return (
        weather_long(weather).withColumn("value", F.when(F.col("usable"), F.col("value")))
        .groupBy("location_id", "model", "valid_time", "available_at")
        .pivot("name", sorted(WEATHER_UNITS)).agg(F.first("value", ignorenulls=True))
    )


def hourly_features(
    spark: SparkSession, pm25: DataFrame, weather: DataFrame, context: BatchContext
) -> DataFrame:
    """Analytical PM2.5 + weather table (Parquet only, never served).

    It joins the *current* weather vintage, so it is retrospective: forecasting must
    select vintages by ``available_at`` instead.
    """
    mapping = spark.createDataFrame(
        [(m["station_id"], m["location_id"], m["model"]) for m in context.mappings],
        _struct(station_id=_S, location_id=_S, model=_S),
    )
    station = Window.partitionBy("station_id", "model").orderBy("epoch")
    day = station.rangeBetween(-23 * HOUR, 0)
    return (
        pm25.join(F.broadcast(mapping), "station_id", "left")
        .withColumn("valid_time", F.col("hour_start"))
        .hint("merge")
        .join(weather_wide(weather).hint("merge"), ["location_id", "model", "valid_time"], "left")
        .withColumn("epoch", _epoch("hour_start"))
        .withColumn("pm25_mean_24h", F.avg("value_ug_m3").over(day))
        .withColumn("pm25_hours_24h", F.count("value_ug_m3").over(day))
        # A range frame, not lag(): the previous row may not be the previous hour.
        .withColumn("pm25_previous_hour", F.first("value_ug_m3").over(
            station.rangeBetween(-HOUR, -HOUR)))
        .drop("epoch", "valid_time", "quality_flags", "warnings", "usable_count")
    )


# --- Quality summaries -----------------------------------------------------------


def _expected_hours(spark: SparkSession, context: BatchContext) -> DataFrame:
    assert context.window is not None
    spans = []
    for sensor in context.catalog or ():
        if sensor["expected_period_seconds"] != SUPPORTED_CADENCE_SECONDS:
            continue
        start = max(context.window[0], sensor["active_from"] or context.window[0])
        end = min(context.window[1], sensor["active_to"] or context.window[1])
        first = start.replace(minute=0, second=0, microsecond=0)
        first += timedelta(hours=first < start)
        hours = (end - first) // timedelta(hours=1)
        if hours > 0:
            spans.append((sensor["station_id"], sensor["sensor_id"], int(first.timestamp()), hours))
    return (
        spark.createDataFrame(
            spans, _struct(station_id=_S, sensor_id=_S, first=_L, hours=_L))
        .withColumn("i", F.explode(F.expr("sequence(0L, hours - 1)")))
        .select("station_id", "sensor_id", F.date_format(
            F.timestamp_seconds(F.col("first") + F.col("i") * HOUR), TEXT_HOUR
        ).alias("hour"))
    )


def quality_summary(
    spark: SparkSession, facts: DataFrame, current: DataFrame, context: BatchContext
) -> DataFrame:
    """Per-domain hourly counts; see ``streaming.products.quality_buckets``."""
    hour = F.coalesce(
        F.concat(F.substring("event_time", 1, 13), F.lit(":00:00.000000+00:00")),
        F.col("kafka_hour"),
    )
    decided = facts.where(F.col("outcome") == "decision").withColumn("hour", hour)

    def total(condition):
        return F.sum(F.when(condition, 1).otherwise(0))

    base = decided.groupBy("domain", "hour").agg(
        F.count("*").alias("deliveries"),
        total(F.col("disposition") == "accepted").alias("accepted"),
        total(F.col("disposition") == "quarantined").alias("quarantined"),
        total(F.col("usable")).alias("usable"),
    )
    counts = (
        decided.withColumn("item", F.explode(F.expr(
            "concat(transform(quality_flags, f -> struct('flag' AS kind, f AS name)), "
            "transform(repair_actions, r -> struct('repair' AS kind, r AS name)), "
            "IF(quarantine_reason IS NULL, array(), "
            "array(struct('quarantine' AS kind, quarantine_reason AS name))))")))
        .groupBy("domain", "hour", "item.kind", "item.name").agg(F.count("*").alias("count"))
        .groupBy("domain", "hour")
        .agg(F.sort_array(F.collect_list(F.struct("kind", "name", "count"))).alias("counts"))
    )
    same = [F.col("a.domain") == F.col("b.domain"), F.col("a.hour").eqNullSafe(F.col("b.hour"))]
    summary = base.alias("a").join(counts.alias("b"), same, "left").select("a.*", "b.counts")
    if context.catalog is not None and context.window is not None:
        usable = current.where("hourly AND usable").select(
            "station_id", "sensor_id", F.col("event_time").alias("hour"), F.lit(1).alias("hit"))
        expected = (
            _expected_hours(spark, context).join(usable, ["station_id", "sensor_id", "hour"], "left")
            .groupBy(F.lit("pm25").alias("domain"), "hour")
            .agg(F.count("*").alias("expected_sensor_hours"),
                 F.count("hit").alias("usable_expected_sensor_hours"))
        )
        summary = summary.alias("a").join(expected.alias("b"), same, "full").select(
            F.coalesce("a.domain", "b.domain").alias("domain"),
            F.coalesce("a.hour", "b.hour").alias("hour"),
            "deliveries", "accepted", "quarantined", "usable", "counts",
            "expected_sensor_hours", "usable_expected_sensor_hours",
        )
    else:
        summary = summary.withColumn("expected_sensor_hours", F.lit(0)).withColumn(
            "usable_expected_sensor_hours", F.lit(0))
    numbers = ("deliveries", "accepted", "quarantined", "usable", "expected_sensor_hours",
               "usable_expected_sensor_hours")
    return summary.select(
        "domain", "hour", *(F.coalesce(F.col(n).cast("long"), F.lit(0)).alias(n) for n in numbers),
        F.coalesce("counts", F.expr(
            "CAST(array() AS ARRAY<STRUCT<kind: STRING, name: STRING, count: BIGINT>>)"
        )).alias("counts"),
    )
