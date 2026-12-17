"""Shared Spark session, source reading, streaming execution, and evidence I/O for P4.6 demos.

Pure-Python helpers (source resolution, URI joining, progress metric extraction)
have zero optional dependencies so CI can test them without PySpark/pandas.
"""

import json
import os
import re
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

DEMO_NAMES = (
    "output-modes",
    "watermark",
    "stateful",
    "udfs",
    "custom-agg",
    "advanced-agg",
)

DIAGNOSTIC_ISOLATION_NOTE = (
    "Diagnostic path only: isolated from the authoritative correction-aware "
    "serving pipeline. Late or dropped records in diagnostic streaming demos "
    "still reach the immutable raw HDFS archive and the authoritative "
    "speed/batch revision-selection path."
)

_SAFE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


def default_run_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def validate_safe_name(value: str, label: str = "name") -> str:
    if not _SAFE_NAME.fullmatch(value):
        raise ValueError(f"{label} must match {_SAFE_NAME.pattern!r}, got {value!r}")
    return value


def join_uri(base: str, *parts: str) -> str:
    """Join path segments cleanly for both local paths and hdfs:// / file:// URIs."""
    cleaned = [p.strip("/") for p in parts if p and p.strip("/")]
    root = base.rstrip("/")
    if not cleaned:
        return root
    return "/".join([root, *cleaned])


def default_checkpoint_root(output_root: str) -> str:
    """Place checkpoints under ``checkpoints/diagnostics`` sibling to ``diagnostics``."""
    stripped = output_root.rstrip("/")
    if stripped.endswith("/diagnostics"):
        parent = stripped[: -len("/diagnostics")]
        return join_uri(parent, "checkpoints", "diagnostics")
    return join_uri(stripped, "checkpoints", "diagnostics")


def resolve_source(source: str, source_format: str = "auto") -> tuple[str, str]:
    """Resolve ``--source`` and ``--source-format`` into ``(format_name, target)``.

    Explicit prefixes (``kafka:``, ``json:``, ``parquet:``, ``synthetic:``) always
    take precedence when ``source_format == 'auto'``.
    """
    if not source or not source.strip():
        raise ValueError("--source must be a non-empty topic list, path, URI, or synthetic:<N>")
    raw = source.strip()
    for prefix in ("kafka:", "json:", "parquet:", "synthetic:"):
        if raw.startswith(prefix):
            fmt = prefix[:-1]
            target = raw[len(prefix) :]
            if not target:
                raise ValueError(f"missing target after {prefix!r}")
            if source_format != "auto" and source_format != fmt:
                raise ValueError(
                    f"source prefix {fmt!r} conflicts with --source-format={source_format!r}"
                )
            return fmt, target

    if source_format != "auto":
        if source_format not in ("kafka", "json", "parquet", "synthetic"):
            raise ValueError(f"unsupported source format: {source_format}")
        return source_format, raw

    if raw == "synthetic":
        return "synthetic", "200"

    if raw.startswith(("hdfs://", "file://", "/", "./", "../")):
        if raw.endswith((".json", ".jsonl")):
            return "json", raw
        if raw.endswith(".parquet"):
            return "parquet", raw
        if not raw.startswith("hdfs://"):
            local = Path(raw.removeprefix("file://"))
            if local.is_dir():
                if any(local.glob("*.json")) or any(local.glob("*.jsonl")):
                    return "json", raw
                if any(local.glob("*.parquet")):
                    return "parquet", raw
        return "parquet", raw

    local = Path(raw)
    if local.exists():
        if local.is_file():
            return ("json" if local.suffix in (".json", ".jsonl") else "parquet"), raw
        if any(local.glob("*.json")) or any(local.glob("*.jsonl")):
            return "json", raw
        return "parquet", raw

    return "kafka", raw


def extract_state_operator_metrics(
    recent_progress: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Summarize state-store metrics across micro-batches of a streaming query.

    Reports Spark's native ``memoryUsedBytes`` as well as the ``stateMemory``
    alias, plus cumulative ``numRowsDroppedByWatermark`` and latest
    ``numRowsTotal`` per operator.
    """
    total_dropped = 0
    per_operator: dict[str, dict[str, Any]] = {}
    batches: list[dict[str, Any]] = []
    for entry in recent_progress:
        batch_id = entry.get("batchId")
        ops = entry.get("stateOperators") or []
        batch_ops = []
        for op in ops:
            name = str(op.get("operatorName", "unknown"))
            dropped = int(op.get("numRowsDroppedByWatermark", 0) or 0)
            mem = int(op.get("memoryUsedBytes", 0) or 0)
            rows_total = int(op.get("numRowsTotal", 0) or 0)
            rows_updated = int(op.get("numRowsUpdated", 0) or 0)
            rows_removed = int(op.get("numRowsRemoved", 0) or 0)
            total_dropped += dropped
            summary = per_operator.setdefault(
                name,
                {
                    "operatorName": name,
                    "numRowsTotal": 0,
                    "peakRowsTotal": 0,
                    "totalRowsUpdated": 0,
                    "totalRowsRemoved": 0,
                    "numRowsDroppedByWatermark": 0,
                    "memoryUsedBytes": 0,
                    "stateMemory": 0,
                    "peakStateMemory": 0,
                },
            )
            summary["numRowsTotal"] = rows_total
            summary["peakRowsTotal"] = max(summary["peakRowsTotal"], rows_total)
            summary["totalRowsUpdated"] += rows_updated
            summary["totalRowsRemoved"] += rows_removed
            summary["numRowsDroppedByWatermark"] += dropped
            summary["memoryUsedBytes"] = mem
            summary["stateMemory"] = mem
            summary["peakStateMemory"] = max(summary["peakStateMemory"], mem)
            batch_ops.append(
                {
                    "operatorName": name,
                    "numRowsTotal": rows_total,
                    "numRowsUpdated": rows_updated,
                    "numRowsRemoved": rows_removed,
                    "numRowsDroppedByWatermark": dropped,
                    "memoryUsedBytes": mem,
                    "stateMemory": mem,
                }
            )
        batches.append(
            {
                "batchId": batch_id,
                "numInputRows": int(entry.get("numInputRows", 0) or 0),
                "eventTime": entry.get("eventTime") or {},
                "stateOperators": batch_ops,
            }
        )
    latest_rows_total = sum(op["numRowsTotal"] for op in per_operator.values())
    latest_memory = sum(op["stateMemory"] for op in per_operator.values())
    peak_memory = sum(op["peakStateMemory"] for op in per_operator.values())
    return {
        "microBatches": len(recent_progress),
        "numRowsTotal": latest_rows_total,
        "stateMemory": latest_memory,
        "memoryUsedBytes": latest_memory,
        "peakStateMemory": peak_memory,
        "numRowsDroppedByWatermark": total_dropped,
        "operators": per_operator,
        "batches": batches,
    }


def json_default(obj: Any) -> Any:
    if isinstance(obj, datetime):
        if obj.tzinfo is None:
            return obj.replace(tzinfo=UTC).isoformat()
        return obj.astimezone(UTC).isoformat()
    raise TypeError(f"not JSON serializable: {type(obj).__name__}")


def spark_session(
    app_name: str,
    *,
    master: str | None = None,
    shuffle_partitions: int | None = None,
) -> Any:
    """Create or reuse a SparkSession configured for UTC and Arrow pandas UDFs."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.speculation", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    )
    if shuffle_partitions is not None:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()


def write_text(spark: Any, path: str, content: str) -> None:
    """Write UTF-8 text to a local path or Hadoop/HDFS URI."""
    if "://" in path:
        jvm = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        hpath = jvm.org.apache.hadoop.fs.Path(path)
        fs = hpath.getFileSystem(conf)
        parent = hpath.getParent()
        if parent is not None:
            fs.mkdirs(parent)
        stream = fs.create(hpath, True)
        try:
            stream.write(bytearray(content.encode("utf-8")))
        finally:
            stream.close()
        return
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")


def write_json(spark: Any, path: str, payload: Any) -> None:
    text = json.dumps(payload, indent=2, sort_keys=True, default=json_default) + "\n"
    write_text(spark, path, text)


def format_plan(frame: Any) -> str:
    """Return Spark's formatted physical plan string for a DataFrame."""
    explain = frame.sparkSession._jvm.PythonSQLUtils.explainString
    return str(explain(frame._jdf.queryExecution(), "formatted"))


def streaming_plan(spark: Any, query: Any, fallback_df: Any = None) -> str:
    """Return the formatted physical plan of the latest streaming micro-batch."""
    try:
        jsq = query._jsq
        exec_obj = jsq.streamingQuery().lastExecution() if hasattr(jsq, "streamingQuery") else jsq.lastExecution()
        if exec_obj is not None:
            return str(spark._jvm.PythonSQLUtils.explainString(exec_obj, "formatted"))
    except Exception:
        pass
    if fallback_df is not None:
        try:
            return format_plan(fallback_df)
        except Exception:
            pass
    return "(streaming physical plan unavailable: no micro-batch executed)"


def write_evidence_bundle(
    spark: Any,
    run_dir: str,
    *,
    plan: str,
    timings: Mapping[str, Any],
    readme: str,
    progress: Mapping[str, Any] | None = None,
    result_sample: Any = None,
) -> dict[str, str]:
    """Write the standard P4.6 evidence files under ``<output-root>/<demo>/<run-ts>/``."""
    written: dict[str, str] = {}
    plan_path = join_uri(run_dir, "plan.txt")
    write_text(spark, plan_path, plan.rstrip() + "\n")
    written["plan"] = plan_path

    timings_path = join_uri(run_dir, "timings.json")
    write_json(spark, timings_path, dict(timings))
    written["timings"] = timings_path

    readme_path = join_uri(run_dir, "README.md")
    write_text(spark, readme_path, readme.rstrip() + "\n")
    written["readme"] = readme_path

    if progress is not None:
        progress_path = join_uri(run_dir, "progress.json")
        write_json(spark, progress_path, dict(progress))
        written["progress"] = progress_path

    if result_sample is not None:
        sample_path = join_uri(run_dir, "result-sample.json")
        write_json(spark, sample_path, result_sample)
        written["result_sample"] = sample_path

    return written


def stream_event_schema() -> Any:
    """Standardized event schema shared across Kafka and file streaming sources."""
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("delivery_id", T.StringType(), True),
            T.StructField("topic", T.StringType(), True),
            T.StructField("domain", T.StringType(), True),
            T.StructField("disposition", T.StringType(), True),
            T.StructField("usable", T.BooleanType(), True),
            T.StructField("station_id", T.StringType(), True),
            T.StructField("sensor_id", T.StringType(), True),
            T.StructField("event_time", T.TimestampType(), True),
            T.StructField("value", T.DoubleType(), True),
            T.StructField("quality_flags", T.ArrayType(T.StringType()), True),
        ]
    )


def parse_kafka_stream(
    raw_df: Any,
    *,
    dataset: str = "live",
    run_id: str = "live",
    rule_version: str = "rules-v2",
) -> Any:
    """Decode live envelopes or experiment wrappers from Kafka/archive columns."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    from streaming.products import decide_record, fact_from_decision

    parsed_schema = T.StructType(
        [
            T.StructField("delivery_id", T.StringType(), True),
            T.StructField("outcome", T.StringType(), True),
            T.StructField("domain", T.StringType(), True),
            T.StructField("disposition", T.StringType(), True),
            T.StructField("usable", T.BooleanType(), True),
            T.StructField("station_id", T.StringType(), True),
            T.StructField("sensor_id", T.StringType(), True),
            T.StructField("event_time_text", T.StringType(), True),
            T.StructField("value", T.DoubleType(), True),
            T.StructField("quality_flags", T.ArrayType(T.StringType()), True),
        ]
    )

    def _decode(topic: str, partition: int, offset: int, value: Any) -> tuple:
        raw_bytes = None if value is None else bytes(value)
        decided = decide_record(
            topic,
            raw_bytes,
            dataset=dataset,
            run_id=run_id,
            rule_version=rule_version,
        )
        outcome = decided["outcome"]
        delivery_id = decided["delivery_id"]
        if decided["decision"] is None:
            fallback_id = delivery_id or f"{topic}:{partition}:{offset}"
            return (
                fallback_id,
                outcome,
                None,
                outcome,
                False,
                None,
                None,
                None,
                None,
                [],
            )
        fact = fact_from_decision(decided["decision"])
        event_id = fact.get("event_id")
        rev = fact.get("revision_hash")
        if delivery_id is None:
            delivery_id = (
                f"{event_id}:{rev}"
                if event_id and rev
                else f"{topic}:{partition}:{offset}"
            )
        return (
            delivery_id,
            outcome,
            fact.get("domain"),
            fact.get("disposition"),
            bool(fact.get("usable", False)),
            fact.get("station_id") or fact.get("location_id"),
            fact.get("sensor_id"),
            fact.get("event_time"),
            None if fact.get("value") is None else float(fact["value"]),
            list(fact.get("quality_flags") or ()),
        )

    decode_udf = F.udf(_decode, parsed_schema)
    ts_col = "kafka_timestamp" if "kafka_timestamp" in raw_df.columns else "timestamp"
    return (
        raw_df.withColumn("_parsed", decode_udf("topic", "partition", "offset", "value"))
        .select(
            F.col("_parsed.delivery_id").alias("delivery_id"),
            F.col("topic").alias("topic"),
            F.col("_parsed.domain").alias("domain"),
            F.col("_parsed.disposition").alias("disposition"),
            F.col("_parsed.usable").alias("usable"),
            F.col("_parsed.station_id").alias("station_id"),
            F.col("_parsed.sensor_id").alias("sensor_id"),
            F.coalesce(F.to_timestamp("_parsed.event_time_text"), F.col(ts_col)).alias(
                "event_time"
            ),
            F.col("_parsed.value").alias("value"),
            F.col("_parsed.quality_flags").alias("quality_flags"),
        )
    )


def read_event_stream(
    spark: Any,
    *,
    source: str,
    source_format: str = "auto",
    bootstrap_servers: str | None = None,
    starting_offsets: str = "earliest",
    dataset: str = "live",
    run_id: str = "live",
    rule_version: str = "rules-v2",
    max_files_per_trigger: int | None = None,
    max_offsets_per_trigger: int = 20000,
) -> tuple[Any, str]:
    """Open a streaming source normalized to ``stream_event_schema()``."""
    from pyspark.sql import types as T

    fmt, target = resolve_source(source, source_format)
    if fmt == "kafka":
        servers = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", servers)
            .option("subscribe", target)
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
            .load()
        )
        return parse_kafka_stream(
            raw, dataset=dataset, run_id=run_id, rule_version=rule_version
        ), "kafka"

    if fmt == "json":
        reader = spark.readStream.format("json").schema(stream_event_schema())
        if max_files_per_trigger is not None:
            reader = reader.option("maxFilesPerTrigger", max_files_per_trigger)
        return reader.load(target), "json"

    if fmt == "parquet":
        sample_schema = spark.read.parquet(target).schema
        field_types = {field.name: field.dataType for field in sample_schema.fields}
        is_raw_archive = (
            "topic" in field_types
            and "value" in field_types
            and isinstance(field_types["value"], T.BinaryType)
        )
        reader = spark.readStream.format("parquet").schema(
            sample_schema if is_raw_archive else stream_event_schema()
        )
        if max_files_per_trigger is not None:
            reader = reader.option("maxFilesPerTrigger", max_files_per_trigger)
        stream_df = reader.load(target)
        if is_raw_archive:
            return parse_kafka_stream(
                stream_df, dataset=dataset, run_id=run_id, rule_version=rule_version
            ), "parquet-archive"
        return stream_df, "parquet"

    raise ValueError(f"streaming demos require kafka, json, or parquet source, got {fmt!r}")


def run_streaming_query(
    spark: Any,
    writer: Any,
    *,
    fallback_df: Any = None,
    available_now: bool = True,
    max_seconds: int | None = None,
    trigger_seconds: int = 5,
) -> dict[str, Any]:
    """Start a streaming query, drain or bound by time, and capture plan + progress."""
    use_available_now = available_now or max_seconds is None or max_seconds <= 0
    if use_available_now:
        configured = writer.trigger(availableNow=True)
    else:
        configured = writer.trigger(processingTime=f"{max(1, trigger_seconds)} seconds")

    started = time.perf_counter()
    query = configured.start()
    plan_text = ""
    last_progress: dict[str, Any] | None = None
    recent_progress: list[dict[str, Any]] = []
    try:
        if use_available_now:
            query.awaitTermination()
        else:
            query.awaitTermination(timeout=float(max_seconds))
        last_progress = query.lastProgress
        recent_progress = list(query.recentProgress)
        plan_text = streaming_plan(spark, query, fallback_df=fallback_df)
    finally:
        if query.isActive:
            query.stop()
    elapsed = round(time.perf_counter() - started, 4)
    return {
        "plan": plan_text,
        "lastProgress": last_progress,
        "recentProgress": recent_progress,
        "elapsed_seconds": elapsed,
        "trigger_mode": "availableNow" if use_available_now else f"processingTime({trigger_seconds}s, max={max_seconds}s)",
    }


def synthetic_product_rows(count: int = 240) -> list[tuple]:
    """Deterministic synthetic station-hour product rows for self-contained demos/tests."""
    base = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    stations = ("openaq:101", "openaq:102", "openaq:103", "openaq:104")
    rows: list[tuple] = []
    for i in range(max(1, count)):
        station = stations[i % len(stations)]
        hour_offset = i // len(stations)
        hour_dt = base + timedelta(hours=hour_offset)
        hour_str = hour_dt.isoformat(timespec="microseconds")
        day_str = hour_str[:10]
        domain = "pm25" if i % 5 != 4 else "weather"
        if i % 19 == 0:
            disposition, value, coverage, flags = "quarantined", None, None, ["invalid_envelope"]
        elif i % 13 == 0:
            disposition, value, coverage, flags = "accepted", -2.5, 0.0, ["negative_value"]
        elif i % 11 == 0:
            disposition, value, coverage, flags = "accepted", 18.0, 0.5, ["source_flagged"]
        elif i % 17 == 0:
            disposition, value, coverage, flags = "accepted", 280.0, 1.0, []
        else:
            val = round(8.0 + ((i * 17) % 140) * 0.75, 2)
            cov = 1.0 if i % 3 != 0 else 0.5
            disposition, value, coverage, flags = "accepted", val, cov, []
        usable = disposition == "accepted" and value is not None and value >= 0.0 and not flags
        rows.append(
            (
                station,
                hour_str,
                day_str,
                domain,
                disposition,
                value,
                coverage,
                usable,
                flags,
            )
        )
    return rows


def read_product_frame(spark: Any, *, source: str, source_format: str = "auto") -> tuple[Any, str]:
    """Read product/decision Parquet (or JSON or ``synthetic:<N>``) into a common schema.

    Output columns: ``station_id``, ``hour_start``, ``day``, ``domain``,
    ``disposition``, ``value_ug_m3``, ``coverage``, ``usable``, ``quality_flags``.
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    fmt, target = resolve_source(source, source_format)
    if fmt == "synthetic":
        n = int(target)
        schema = T.StructType(
            [
                T.StructField("station_id", T.StringType(), False),
                T.StructField("hour_start", T.StringType(), False),
                T.StructField("day", T.StringType(), False),
                T.StructField("domain", T.StringType(), False),
                T.StructField("disposition", T.StringType(), False),
                T.StructField("value_ug_m3", T.DoubleType(), True),
                T.StructField("coverage", T.DoubleType(), True),
                T.StructField("usable", T.BooleanType(), False),
                T.StructField("quality_flags", T.ArrayType(T.StringType()), True),
            ]
        )
        return spark.createDataFrame(synthetic_product_rows(n), schema), "synthetic"

    raw = spark.read.json(target) if fmt == "json" else spark.read.parquet(target)
    cols = set(raw.columns)

    station_col = (
        F.coalesce(F.col("station_id"), F.col("location_id"))
        if {"station_id", "location_id"} <= cols
        else (
            F.col("station_id")
            if "station_id" in cols
            else (F.col("location_id") if "location_id" in cols else F.lit("unknown"))
        )
    )
    if "hour_start" in cols:
        hour_col = F.col("hour_start").cast("string")
    elif "event_time" in cols:
        hour_col = F.col("event_time").cast("string")
    elif "valid_time" in cols:
        hour_col = F.col("valid_time").cast("string")
    else:
        hour_col = F.lit(None).cast("string")

    day_col = F.col("day").cast("string") if "day" in cols else F.substring(hour_col, 1, 10)
    domain_col = F.col("domain").cast("string") if "domain" in cols else F.lit("pm25")
    disposition_col = (
        F.col("disposition").cast("string") if "disposition" in cols else F.lit("accepted")
    )
    if "value_ug_m3" in cols:
        val_col = F.col("value_ug_m3").cast("double")
    elif "value" in cols:
        val_col = F.col("value").cast("double")
    else:
        val_col = F.lit(None).cast("double")

    cov_col = F.col("coverage").cast("double") if "coverage" in cols else F.lit(1.0).cast("double")
    usable_col = F.col("usable").cast("boolean") if "usable" in cols else val_col.isNotNull()
    flags_col = (
        F.col("quality_flags")
        if "quality_flags" in cols
        else F.array().cast("array<string>")
    )

    normalized = raw.select(
        station_col.alias("station_id"),
        hour_col.alias("hour_start"),
        day_col.alias("day"),
        domain_col.alias("domain"),
        disposition_col.alias("disposition"),
        val_col.alias("value_ug_m3"),
        cov_col.alias("coverage"),
        usable_col.alias("usable"),
        flags_col.alias("quality_flags"),
    )
    return normalized, fmt
