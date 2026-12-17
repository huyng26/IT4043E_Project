"""Demo 1: Structured Streaming output modes (append, update, complete).

Runs three clearly isolated diagnostic queries over live/experiment Kafka topics
(or a file source in tests):

- ``append``: stateless parsed decisions written to Parquet under
  ``<output-root>/output-modes/<run-ts>/append/data``.
- ``update``: running per-station counts and mean PM2.5 emitted via
  ``outputMode("update")`` and ``foreachBatch`` (Spark's memory sink does not
  support update mode).
- ``complete``: totals over a small, bounded key space
  ``(topic, domain, disposition)`` emitted via ``outputMode("complete")`` to a
  memory sink and saved as a compact JSON sample.

All checkpoints live under ``checkpoints/diagnostics/output_modes/`` and never
touch the authoritative speed/archive checkpoints or serving MongoDB.
"""

import uuid
from typing import Any

from streaming.demos.common import (
    DIAGNOSTIC_ISOLATION_NOTE,
    default_checkpoint_root,
    default_run_id,
    join_uri,
    read_event_stream,
    run_streaming_query,
    validate_safe_name,
    write_evidence_bundle,
    write_json,
    write_text,
)

OUTPUT_MODES = ("append", "update", "complete")


def _run_append(
    spark: Any,
    stream_df: Any,
    *,
    run_dir: str,
    checkpoint_dir: str,
    available_now: bool,
    max_seconds: int | None,
    trigger_seconds: int,
) -> dict[str, Any]:
    data_dir = join_uri(run_dir, "append", "data")
    projected = stream_df.select(
        "delivery_id",
        "topic",
        "domain",
        "disposition",
        "usable",
        "station_id",
        "event_time",
        "value",
        "quality_flags",
    )
    writer = (
        projected.writeStream.queryName(f"diag_append_{uuid.uuid4().hex[:8]}")
        .format("parquet")
        .outputMode("append")
        .option("path", data_dir)
        .option("checkpointLocation", checkpoint_dir)
    )
    result = run_streaming_query(
        spark,
        writer,
        fallback_df=projected,
        available_now=available_now,
        max_seconds=max_seconds,
        trigger_seconds=trigger_seconds,
    )
    sample_rows: list[dict[str, Any]] = []
    row_count = 0
    try:
        written_df = spark.read.parquet(data_dir)
        row_count = written_df.count()
        sample_rows = [
            row.asDict(recursive=True)
            for row in written_df.orderBy("event_time", "delivery_id").limit(20).collect()
        ]
    except Exception:
        row_count = 0
        sample_rows = []
    return {
        "mode": "append",
        "data_path": data_dir,
        "checkpoint": checkpoint_dir,
        "output_row_count": row_count,
        "sample": sample_rows,
        **result,
    }


def _run_update(
    spark: Any,
    stream_df: Any,
    *,
    run_dir: str,
    checkpoint_dir: str,
    available_now: bool,
    max_seconds: int | None,
    trigger_seconds: int,
) -> dict[str, Any]:
    from pyspark.sql import functions as F

    data_dir = join_uri(run_dir, "update", "data")
    station_counts = (
        stream_df.where(F.col("station_id").isNotNull())
        .groupBy("station_id")
        .agg(
            F.count("*").alias("record_count"),
            F.sum(F.when(F.col("usable"), 1).otherwise(0)).alias("usable_count"),
            F.avg(F.when(F.col("usable"), F.col("value"))).alias("mean_pm25"),
        )
    )
    batches: list[dict[str, Any]] = []
    latest_by_station: dict[str, dict[str, Any]] = {}

    def on_batch(batch_df: Any, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [
                row.asDict(recursive=True)
                for row in batch_df.orderBy("station_id").limit(200).collect()
            ]
            if rows:
                batch_df.withColumn("batch_id", F.lit(batch_id)).write.mode("append").parquet(
                    data_dir
                )
            for row in rows:
                latest_by_station[str(row["station_id"])] = row
            batches.append({"batch_id": batch_id, "updated_stations": len(rows), "rows": rows[:20]})
        finally:
            batch_df.unpersist()

    writer = (
        station_counts.writeStream.queryName(f"diag_update_{uuid.uuid4().hex[:8]}")
        .outputMode("update")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(on_batch)
    )
    result = run_streaming_query(
        spark,
        writer,
        fallback_df=station_counts,
        available_now=available_now,
        max_seconds=max_seconds,
        trigger_seconds=trigger_seconds,
    )
    return {
        "mode": "update",
        "data_path": data_dir,
        "checkpoint": checkpoint_dir,
        "batches_observed": len(batches),
        "latest_by_station": [latest_by_station[k] for k in sorted(latest_by_station)],
        "batch_updates": batches,
        **result,
    }


def _run_complete(
    spark: Any,
    stream_df: Any,
    *,
    checkpoint_dir: str,
    available_now: bool,
    max_seconds: int | None,
    trigger_seconds: int,
) -> dict[str, Any]:
    from pyspark.sql import functions as F

    # Strictly bounded key space: (topic, domain, disposition) has <30 distinct keys.
    totals = stream_df.groupBy(
        F.coalesce("topic", F.lit("unknown")).alias("topic"),
        F.coalesce("domain", F.lit("unknown")).alias("domain"),
        F.coalesce("disposition", F.lit("unknown")).alias("disposition"),
    ).agg(
        F.count("*").alias("record_count"),
        F.sum(F.when(F.col("usable"), 1).otherwise(0)).alias("usable_count"),
    )
    table_name = f"diag_complete_{uuid.uuid4().hex[:8]}"
    writer = (
        totals.writeStream.queryName(table_name)
        .format("memory")
        .outputMode("complete")
        .option("checkpointLocation", checkpoint_dir)
    )
    result = run_streaming_query(
        spark,
        writer,
        fallback_df=totals,
        available_now=available_now,
        max_seconds=max_seconds,
        trigger_seconds=trigger_seconds,
    )
    try:
        rows = [
            row.asDict(recursive=True)
            for row in spark.table(table_name)
            .orderBy("topic", "domain", "disposition")
            .collect()
        ]
    finally:
        spark.catalog.dropTempView(table_name)
    return {
        "mode": "complete",
        "checkpoint": checkpoint_dir,
        "key_space_note": "Bounded key space (topic, domain, disposition); safe for complete mode.",
        "totals": rows,
        **result,
    }


def run_output_modes_demo(
    spark: Any,
    *,
    source: str,
    output_root: str,
    run_id: str | None = None,
    mode: str = "all",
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
    """Run append, update, and/or complete Structured Streaming diagnostic queries."""
    selected = OUTPUT_MODES if mode == "all" else (mode,)
    for m in selected:
        if m not in OUTPUT_MODES:
            raise ValueError(f"mode must be 'all' or one of {OUTPUT_MODES}, got {mode!r}")

    run_ts = validate_safe_name(run_id or default_run_id(), "run_id")
    run_dir = join_uri(output_root, "output-modes", run_ts)
    ckpt_base = checkpoint_root or default_checkpoint_root(output_root)

    mode_results: dict[str, dict[str, Any]] = {}
    resolved_fmt = ""
    for m in selected:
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
        ckpt_dir = join_uri(ckpt_base, "output_modes", m, run_ts)
        if m == "append":
            res = _run_append(
                spark,
                stream_df,
                run_dir=run_dir,
                checkpoint_dir=ckpt_dir,
                available_now=available_now,
                max_seconds=max_seconds,
                trigger_seconds=trigger_seconds,
            )
        elif m == "update":
            res = _run_update(
                spark,
                stream_df,
                run_dir=run_dir,
                checkpoint_dir=ckpt_dir,
                available_now=available_now,
                max_seconds=max_seconds,
                trigger_seconds=trigger_seconds,
            )
        else:
            res = _run_complete(
                spark,
                stream_df,
                checkpoint_dir=ckpt_dir,
                available_now=available_now,
                max_seconds=max_seconds,
                trigger_seconds=trigger_seconds,
            )
        mode_results[m] = res
        write_text(spark, join_uri(run_dir, m, "plan.txt"), res["plan"].rstrip() + "\n")
        write_json(
            spark,
            join_uri(run_dir, m, "progress.json"),
            {
                "mode": m,
                "lastProgress": res["lastProgress"],
                "recentProgress": res["recentProgress"],
            },
        )

    combined_plan = "\n\n".join(
        f"=== output_mode: {m} ===\n{mode_results[m]['plan']}" for m in selected
    )
    combined_progress = {
        "demo": "output-modes",
        "run_id": run_ts,
        "diagnostic_isolation_note": DIAGNOSTIC_ISOLATION_NOTE,
        "modes": {
            m: {
                "lastProgress": mode_results[m]["lastProgress"],
                "recentProgress": mode_results[m]["recentProgress"],
            }
            for m in selected
        },
    }
    timings = {
        "demo": "output-modes",
        "run_id": run_ts,
        "source": source,
        "source_format": resolved_fmt,
        "modes": list(selected),
        "elapsed_seconds": {m: mode_results[m]["elapsed_seconds"] for m in selected},
        "total_elapsed_seconds": round(
            sum(mode_results[m]["elapsed_seconds"] for m in selected), 4
        ),
        "trigger_modes": {m: mode_results[m]["trigger_mode"] for m in selected},
        "diagnostic_isolation_note": DIAGNOSTIC_ISOLATION_NOTE,
    }
    sample = {
        "demo": "output-modes",
        "run_id": run_ts,
        "append": (
            {
                "output_row_count": mode_results["append"]["output_row_count"],
                "sample": mode_results["append"]["sample"],
            }
            if "append" in mode_results
            else None
        ),
        "update": (
            {
                "batches_observed": mode_results["update"]["batches_observed"],
                "latest_by_station": mode_results["update"]["latest_by_station"],
            }
            if "update" in mode_results
            else None
        ),
        "complete": (
            {
                "key_space_note": mode_results["complete"]["key_space_note"],
                "totals": mode_results["complete"]["totals"],
            }
            if "complete" in mode_results
            else None
        ),
    }
    readme_lines = [
        f"# Structured Streaming Output Modes Demo (`{run_ts}`)",
        "",
        DIAGNOSTIC_ISOLATION_NOTE,
        "",
        "## Queries executed",
        "",
        "| Mode | Query | Sink | Elapsed (s) |",
        "| --- | --- | --- | ---: |",
    ]
    sink_desc = {
        "append": "Parquet (`append/data`)",
        "update": "`foreachBatch` (per-station running counts + Parquet log)",
        "complete": "Memory sink (bounded `(topic, domain, disposition)` totals)",
    }
    query_desc = {
        "append": "Per-record parsed decisions",
        "update": "Running per-station count & usable mean PM2.5",
        "complete": "Bounded per-topic / per-domain / per-disposition totals",
    }
    for m in selected:
        readme_lines.append(
            f"| `{m}` | {query_desc[m]} | {sink_desc[m]} | {mode_results[m]['elapsed_seconds']:.4f} |"
        )
    readme_lines.extend(
        [
            "",
            "## Files",
            "- `plan.txt` (and `<mode>/plan.txt`): formatted Spark physical plans",
            "- `progress.json` (and `<mode>/progress.json`): `lastProgress` and `recentProgress`",
            "- `result-sample.json`: compact output sample per mode",
            "- `timings.json`: per-mode elapsed timings and trigger configuration",
        ]
    )
    files = write_evidence_bundle(
        spark,
        run_dir,
        plan=combined_plan,
        timings=timings,
        readme="\n".join(readme_lines),
        progress=combined_progress,
        result_sample=sample,
    )
    return {
        "demo": "output-modes",
        "run_dir": run_dir,
        "files": files,
        "modes": mode_results,
        "timings": timings,
        "sample": sample,
    }
