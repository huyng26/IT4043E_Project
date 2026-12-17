"""Demo 2: Event-time watermarking, deduplication within watermark, and late data.

Demonstrates an event-time tumbling 1-hour PM2.5 window per station using
``withWatermark("event_time", watermark_delay)`` (default ``24 hours``) and
``dropDuplicatesWithinWatermark(["delivery_id"])`` in ``append`` mode.

Reports ``numRowsDroppedByWatermark`` and watermark progression from Spark's
``StreamingQueryProgress.stateOperators``.

IMPORTANT: This query is strictly diagnostic and separate from the authoritative
correction-aware serving path. Late events beyond the diagnostic watermark still
reach the immutable raw archive and the speed/batch revision-selection path.
"""

import uuid
from typing import Any

from streaming.demos.common import (
    DIAGNOSTIC_ISOLATION_NOTE,
    default_checkpoint_root,
    default_run_id,
    extract_state_operator_metrics,
    join_uri,
    read_event_stream,
    run_streaming_query,
    validate_safe_name,
    write_evidence_bundle,
)


def run_watermark_demo(
    spark: Any,
    *,
    source: str,
    output_root: str,
    run_id: str | None = None,
    watermark_delay: str = "24 hours",
    window_duration: str = "1 hour",
    source_format: str = "auto",
    bootstrap_servers: str | None = None,
    starting_offsets: str = "earliest",
    dataset: str = "live",
    experiment_run_id: str = "live",
    rule_version: str = "rules-v2",
    checkpoint_root: str | None = None,
    available_now: bool = True,
    max_seconds: int | None = None,
    trigger_seconds: int = 5,
    max_files_per_trigger: int | None = None,
) -> dict[str, Any]:
    """Run event-time watermarked 1-hour PM2.5 tumbling window with dedup."""
    from pyspark.sql import functions as F

    run_ts = validate_safe_name(run_id or default_run_id(), "run_id")
    run_dir = join_uri(output_root, "watermark", run_ts)
    ckpt_base = checkpoint_root or default_checkpoint_root(output_root)
    ckpt_dir = join_uri(ckpt_base, "watermark", run_ts)
    data_dir = join_uri(run_dir, "data")

    stream_df, resolved_fmt = read_event_stream(
        spark,
        source=source,
        source_format=source_format,
        bootstrap_servers=bootstrap_servers,
        starting_offsets=starting_offsets,
        dataset=dataset,
        run_id=experiment_run_id,
        rule_version=rule_version,
        max_files_per_trigger=max_files_per_trigger,
    )

    pm25_events = stream_df.where(
        (F.coalesce(F.col("domain"), F.lit("pm25")) == "pm25")
        & F.col("station_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("delivery_id").isNotNull()
    )

    watermarked = pm25_events.withWatermark(
        "event_time", watermark_delay
    ).dropDuplicatesWithinWatermark(["delivery_id"])

    windowed = (
        watermarked.groupBy(
            F.window("event_time", window_duration).alias("event_window"),
            "station_id",
        )
        .agg(
            F.count("*").alias("record_count"),
            F.sum(F.when(F.col("usable"), 1).otherwise(0)).alias("usable_count"),
            F.avg(F.when(F.col("usable"), F.col("value"))).alias("mean_pm25"),
            F.min("event_time").alias("min_event_time"),
            F.max("event_time").alias("max_event_time"),
        )
        .select(
            "station_id",
            F.date_format(F.col("event_window.start"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
                "window_start"
            ),
            F.date_format(F.col("event_window.end"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
                "window_end"
            ),
            "record_count",
            "usable_count",
            "mean_pm25",
            F.date_format(F.col("min_event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
                "min_event_time"
            ),
            F.date_format(F.col("max_event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
                "max_event_time"
            ),
        )
    )

    emitted_windows: list[dict[str, Any]] = []

    def on_batch(batch_df: Any, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [
                row.asDict(recursive=True)
                for row in batch_df.orderBy("station_id", "window_start").collect()
            ]
            if rows:
                batch_df.write.mode("append").parquet(data_dir)
                emitted_windows.extend(rows)
        finally:
            batch_df.unpersist()

    writer = (
        windowed.writeStream.queryName(f"diag_watermark_{uuid.uuid4().hex[:8]}")
        .outputMode("append")
        .option("checkpointLocation", ckpt_dir)
        .foreachBatch(on_batch)
    )
    query_result = run_streaming_query(
        spark,
        writer,
        fallback_df=windowed,
        available_now=available_now,
        max_seconds=max_seconds,
        trigger_seconds=trigger_seconds,
    )

    state_metrics = extract_state_operator_metrics(query_result["recentProgress"])
    progress = {
        "demo": "watermark",
        "run_id": run_ts,
        "watermark_delay": watermark_delay,
        "window_duration": window_duration,
        "checkpoint": ckpt_dir,
        "diagnostic_isolation_note": DIAGNOSTIC_ISOLATION_NOTE,
        "stateMetrics": state_metrics,
        "lastProgress": query_result["lastProgress"],
        "recentProgress": query_result["recentProgress"],
    }
    timings = {
        "demo": "watermark",
        "run_id": run_ts,
        "source": source,
        "source_format": resolved_fmt,
        "watermark_delay": watermark_delay,
        "window_duration": window_duration,
        "trigger_mode": query_result["trigger_mode"],
        "elapsed_seconds": query_result["elapsed_seconds"],
        "micro_batches": state_metrics["microBatches"],
        "emitted_windows": len(emitted_windows),
        "numRowsDroppedByWatermark": state_metrics["numRowsDroppedByWatermark"],
        "numRowsTotal": state_metrics["numRowsTotal"],
        "stateMemory": state_metrics["stateMemory"],
        "diagnostic_isolation_note": DIAGNOSTIC_ISOLATION_NOTE,
    }
    sample = {
        "demo": "watermark",
        "run_id": run_ts,
        "watermark_delay": watermark_delay,
        "window_duration": window_duration,
        "numRowsDroppedByWatermark": state_metrics["numRowsDroppedByWatermark"],
        "emitted_window_count": len(emitted_windows),
        "windows": emitted_windows[:50],
        "diagnostic_isolation_note": DIAGNOSTIC_ISOLATION_NOTE,
    }
    readme = "\n".join(
        [
            f"# Watermarking & Late-Data Demo (`{run_ts}`)",
            "",
            f"> **Isolation notice:** {DIAGNOSTIC_ISOLATION_NOTE}",
            "",
            "## Configuration",
            f"- Watermark delay: `{watermark_delay}` on `event_time`",
            f"- Tumbling window: `{window_duration}` per `station_id`",
            "- Deduplication: `dropDuplicatesWithinWatermark([\"delivery_id\"])`",
            "- Output mode: `append` (windows emit once `window_end <= watermark`)",
            f"- Checkpoint: `{ckpt_dir}`",
            "",
            "## Observed metrics",
            f"- Micro-batches executed: `{state_metrics['microBatches']}`",
            f"- Rows dropped by watermark (`numRowsDroppedByWatermark`): `{state_metrics['numRowsDroppedByWatermark']}`",
            f"- Finalized windows emitted: `{len(emitted_windows)}`",
            f"- State rows (`numRowsTotal`): `{state_metrics['numRowsTotal']}`",
            f"- State memory (`stateMemory` / `memoryUsedBytes`): `{state_metrics['stateMemory']}` bytes",
            f"- Elapsed time: `{query_result['elapsed_seconds']:.4f}` s",
        ]
    )
    files = write_evidence_bundle(
        spark,
        run_dir,
        plan=query_result["plan"],
        timings=timings,
        readme=readme,
        progress=progress,
        result_sample=sample,
    )
    return {
        "demo": "watermark",
        "run_dir": run_dir,
        "files": files,
        "emitted_windows": emitted_windows,
        "state_metrics": state_metrics,
        "timings": timings,
        "progress": progress,
    }
