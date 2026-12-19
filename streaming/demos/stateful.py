"""Demo 3: Arbitrary stateful streaming operator (``applyInPandasWithState``).

Tracks per-station PM2.5 state across micro-batches in Spark 3.5 using
``GroupedData.applyInPandasWithState``:

- ``last_value``: last usable PM2.5 value seen for the station;
- ``last_event_epoch_ms``: latest event timestamp (epoch ms);
- ``flatline_count``: consecutive readings within ``flatline_tolerance`` of the
  previous value;
- ``reading_count``: cumulative usable readings processed across micro-batches
  and checkpoint restarts;
- ``ewma_value``: exponentially weighted moving average for spike detection;
- ``spike_flag``: ``True`` when ``|value - ewma_value| >= spike_delta``.

Uses a configurable processing-time or event-time timeout (default:
``ProcessingTimeTimeout``) and writes checkpoints under
``checkpoints/diagnostics/stateful/``. State-store metrics (``numRowsTotal``,
``stateMemory`` / ``memoryUsedBytes``) are captured in ``progress.json``.
"""

import math
import uuid
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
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

DEFAULT_FLATLINE_TOLERANCE = 0.0
DEFAULT_SPIKE_DELTA = 50.0
DEFAULT_EWMA_ALPHA = 0.3


@dataclass(frozen=True)
class StationState:
    """Immutable per-station state persisted in Spark's state store."""

    last_value: float
    last_event_epoch_ms: int
    flatline_count: int
    reading_count: int
    ewma_value: float
    spike_flag: bool

    def as_tuple(self) -> tuple[float, int, int, int, float, bool]:
        """Plain Python primitives required by PySpark ``GroupState.update``."""
        return (
            float(self.last_value),
            int(self.last_event_epoch_ms),
            int(self.flatline_count),
            int(self.reading_count),
            float(self.ewma_value),
            bool(self.spike_flag),
        )

    @classmethod
    def from_tuple(cls, raw: tuple[Any, ...]) -> "StationState":
        return cls(
            last_value=float(raw[0]),
            last_event_epoch_ms=int(raw[1]),
            flatline_count=int(raw[2]),
            reading_count=int(raw[3]),
            ewma_value=float(raw[4]),
            spike_flag=bool(raw[5]),
        )


def update_station_state(
    previous: StationState | None,
    readings: Iterable[tuple[int, float]],
    *,
    flatline_tolerance: float = DEFAULT_FLATLINE_TOLERANCE,
    spike_delta: float = DEFAULT_SPIKE_DELTA,
    ewma_alpha: float = DEFAULT_EWMA_ALPHA,
) -> StationState | None:
    """Pure-Python per-station state transition over ``(epoch_ms, value)`` pairs.

    Readings are ordered by ``epoch_ms`` so within-batch ordering is deterministic.
    Non-finite values are ignored.
    """
    valid = [
        (int(ts), float(val))
        for ts, val in readings
        if val is not None and math.isfinite(float(val))
    ]
    if not valid:
        return previous
    valid.sort(key=lambda pair: pair[0])

    state = previous
    for ts, val in valid:
        if state is None:
            state = StationState(
                last_value=val,
                last_event_epoch_ms=ts,
                flatline_count=1,
                reading_count=1,
                ewma_value=val,
                spike_flag=False,
            )
        else:
            is_flat = abs(val - state.last_value) <= flatline_tolerance
            flatline_count = state.flatline_count + 1 if is_flat else 1
            spike_flag = abs(val - state.ewma_value) >= spike_delta
            ewma_value = ewma_alpha * val + (1.0 - ewma_alpha) * state.ewma_value
            state = StationState(
                last_value=val,
                last_event_epoch_ms=max(state.last_event_epoch_ms, ts),
                flatline_count=flatline_count,
                reading_count=state.reading_count + 1,
                ewma_value=ewma_value,
                spike_flag=spike_flag,
            )
    return state


def state_schema() -> Any:
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("last_value", T.DoubleType(), False),
            T.StructField("last_event_epoch_ms", T.LongType(), False),
            T.StructField("flatline_count", T.IntegerType(), False),
            T.StructField("reading_count", T.LongType(), False),
            T.StructField("ewma_value", T.DoubleType(), False),
            T.StructField("spike_flag", T.BooleanType(), False),
        ]
    )


def output_schema() -> Any:
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("station_id", T.StringType(), False),
            T.StructField("event_time_epoch_ms", T.LongType(), False),
            T.StructField("last_value", T.DoubleType(), False),
            T.StructField("flatline_count", T.IntegerType(), False),
            T.StructField("reading_count", T.LongType(), False),
            T.StructField("ewma_value", T.DoubleType(), False),
            T.StructField("spike_flag", T.BooleanType(), False),
            T.StructField("timed_out", T.BooleanType(), False),
        ]
    )


def _state_output_df(station_id: str, state_obj: StationState, *, timed_out: bool) -> Any:
    import pandas as pd

    return pd.DataFrame(
        {
            "station_id": pd.Series([station_id], dtype="object"),
            "event_time_epoch_ms": pd.Series([int(state_obj.last_event_epoch_ms)], dtype="int64"),
            "last_value": pd.Series([float(state_obj.last_value)], dtype="float64"),
            "flatline_count": pd.Series([int(state_obj.flatline_count)], dtype="int32"),
            "reading_count": pd.Series([int(state_obj.reading_count)], dtype="int64"),
            "ewma_value": pd.Series([float(state_obj.ewma_value)], dtype="float64"),
            "spike_flag": pd.Series([bool(state_obj.spike_flag)], dtype="bool"),
            "timed_out": pd.Series([bool(timed_out)], dtype="bool"),
        }
    )


def build_state_updater(
    *,
    timeout_mode: str = "processing",
    timeout_seconds: int = 3600,
    flatline_tolerance: float = DEFAULT_FLATLINE_TOLERANCE,
    spike_delta: float = DEFAULT_SPIKE_DELTA,
    ewma_alpha: float = DEFAULT_EWMA_ALPHA,
):
    """Build the ``applyInPandasWithState`` callback closure."""
    timeout_ms = max(1, int(timeout_seconds)) * 1000

    def _apply(
        key: tuple[Any, ...],
        pdfs: Iterator[Any],
        state: Any,
    ) -> Iterator[Any]:
        import pandas as pd

        station_id = str(key[0])
        if state.hasTimedOut:
            if state.exists:
                prev = StationState.from_tuple(state.get)
                state.remove()
                yield _state_output_df(station_id, prev, timed_out=True)
            return

        frames = [pdf for pdf in pdfs if not pdf.empty]
        if not frames:
            return
        combined = pd.concat(frames, ignore_index=True)
        readings: list[tuple[int, float]] = []
        for ts_val, pm_val in zip(
            combined["event_time_epoch_ms"].tolist(),
            combined["value"].tolist(),
        ):
            if ts_val is None or pm_val is None:
                continue
            if isinstance(pm_val, float) and not math.isfinite(pm_val):
                continue
            readings.append((int(ts_val), float(pm_val)))

        prev_state = StationState.from_tuple(state.get) if state.exists else None
        updated = update_station_state(
            prev_state,
            readings,
            flatline_tolerance=flatline_tolerance,
            spike_delta=spike_delta,
            ewma_alpha=ewma_alpha,
        )
        if updated is None:
            return

        state.update(updated.as_tuple())
        if timeout_mode == "event":
            watermark_ms = int(state.getCurrentWatermarkMs())
            state.setTimeoutTimestamp(max(updated.last_event_epoch_ms, watermark_ms) + timeout_ms)
        else:
            state.setTimeoutDuration(timeout_ms)

        yield _state_output_df(station_id, updated, timed_out=False)

    return _apply


def run_stateful_demo(
    spark: Any,
    *,
    source: str,
    output_root: str,
    run_id: str | None = None,
    checkpoint_dir: str | None = None,
    checkpoint_root: str | None = None,
    timeout_mode: str = "processing",
    timeout_seconds: int = 3600,
    watermark_delay: str = "24 hours",
    flatline_tolerance: float = DEFAULT_FLATLINE_TOLERANCE,
    spike_delta: float = DEFAULT_SPIKE_DELTA,
    ewma_alpha: float = DEFAULT_EWMA_ALPHA,
    source_format: str = "auto",
    bootstrap_servers: str | None = None,
    starting_offsets: str = "earliest",
    dataset: str = "live",
    experiment_run_id: str = "live",
    rule_version: str = "rules-v2",
    available_now: bool = True,
    max_seconds: int | None = None,
    trigger_seconds: int = 5,
    max_files_per_trigger: int | None = None,
) -> dict[str, Any]:
    """Run the per-station ``applyInPandasWithState`` diagnostic streaming demo."""
    from pyspark.sql import functions as F
    from pyspark.sql.streaming.state import GroupStateTimeout

    if timeout_mode not in ("processing", "event"):
        raise ValueError(f"timeout_mode must be 'processing' or 'event', got {timeout_mode!r}")

    run_ts = validate_safe_name(run_id or default_run_id(), "run_id")
    run_dir = join_uri(output_root, "stateful", run_ts)
    if checkpoint_dir is None:
        ckpt_base = checkpoint_root or default_checkpoint_root(output_root)
        checkpoint_dir = join_uri(ckpt_base, "stateful", run_ts)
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

    pm25_stream = (
        stream_df.where(
            (F.coalesce(F.col("domain"), F.lit("pm25")) == "pm25")
            & F.col("station_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("value").isNotNull()
            & ~F.isnan(F.col("value"))
            & F.coalesce(F.col("usable"), F.lit(True))
        )
        .select(
            "station_id",
            "event_time",
            (F.unix_timestamp("event_time") * F.lit(1000)).cast("long").alias("event_time_epoch_ms"),
            F.col("value").cast("double").alias("value"),
        )
    )

    if timeout_mode == "event":
        pm25_stream = pm25_stream.withWatermark("event_time", watermark_delay)
        timeout_conf = GroupStateTimeout.EventTimeTimeout
    else:
        timeout_conf = GroupStateTimeout.ProcessingTimeTimeout

    updater = build_state_updater(
        timeout_mode=timeout_mode,
        timeout_seconds=timeout_seconds,
        flatline_tolerance=flatline_tolerance,
        spike_delta=spike_delta,
        ewma_alpha=ewma_alpha,
    )
    stateful_df = pm25_stream.groupBy("station_id").applyInPandasWithState(
        updater,
        outputStructType=output_schema(),
        stateStructType=state_schema(),
        outputMode="update",
        timeoutConf=timeout_conf,
    )

    latest_states: dict[str, dict[str, Any]] = {}
    emitted_batches: list[dict[str, Any]] = []

    def on_batch(batch_df: Any, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [
                row.asDict(recursive=True)
                for row in batch_df.orderBy("station_id").collect()
            ]
            if rows:
                batch_df.withColumn("batch_id", F.lit(batch_id)).write.mode("append").parquet(
                    data_dir
                )
            for row in rows:
                latest_states[str(row["station_id"])] = row
            emitted_batches.append({"batch_id": batch_id, "rows": rows})
        finally:
            batch_df.unpersist()

    writer = (
        stateful_df.writeStream.queryName(f"diag_stateful_{uuid.uuid4().hex[:8]}")
        .outputMode("update")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(on_batch)
    )
    # With ProcessingTimeTimeout, Spark 3.5 asks for another no-data batch after every
    # batch (a timeout might be due), so an availableNow query never terminates. For a
    # drain-and-exit run, turn no-data batches off for this query only: processing-time
    # timeouts then fire in the next data batch. The conf is read when the query starts.
    drains = available_now or max_seconds is None or max_seconds <= 0
    no_data_key = "spark.sql.streaming.noDataMicroBatches.enabled"
    previous = spark.conf.get(no_data_key, None)
    if drains and timeout_mode == "processing":
        spark.conf.set(no_data_key, "false")
    try:
        query_result = run_streaming_query(
            spark,
            writer,
            fallback_df=stateful_df,
            available_now=available_now,
            max_seconds=max_seconds,
            trigger_seconds=trigger_seconds,
        )
    finally:
        if previous is None:
            spark.conf.unset(no_data_key)
        else:
            spark.conf.set(no_data_key, previous)

    state_metrics = extract_state_operator_metrics(query_result["recentProgress"])
    progress = {
        "demo": "stateful",
        "run_id": run_ts,
        "checkpoint": checkpoint_dir,
        "timeout_mode": timeout_mode,
        "timeout_seconds": timeout_seconds,
        "diagnostic_isolation_note": DIAGNOSTIC_ISOLATION_NOTE,
        "stateMetrics": state_metrics,
        "lastProgress": query_result["lastProgress"],
        "recentProgress": query_result["recentProgress"],
    }
    timings = {
        "demo": "stateful",
        "run_id": run_ts,
        "source": source,
        "source_format": resolved_fmt,
        "checkpoint": checkpoint_dir,
        "timeout_mode": timeout_mode,
        "timeout_seconds": timeout_seconds,
        "trigger_mode": query_result["trigger_mode"],
        "elapsed_seconds": query_result["elapsed_seconds"],
        "micro_batches": state_metrics["microBatches"],
        "stations_tracked": len(latest_states),
        "numRowsTotal": state_metrics["numRowsTotal"],
        "stateMemory": state_metrics["stateMemory"],
        "memoryUsedBytes": state_metrics["memoryUsedBytes"],
        "diagnostic_isolation_note": DIAGNOSTIC_ISOLATION_NOTE,
    }
    sample = {
        "demo": "stateful",
        "run_id": run_ts,
        "checkpoint": checkpoint_dir,
        "latest_states": [latest_states[k] for k in sorted(latest_states)],
        "numRowsTotal": state_metrics["numRowsTotal"],
        "stateMemory": state_metrics["stateMemory"],
        "diagnostic_isolation_note": DIAGNOSTIC_ISOLATION_NOTE,
    }
    readme = "\n".join(
        [
            f"# Arbitrary Stateful Operator Demo (`applyInPandasWithState`, `{run_ts}`)",
            "",
            f"> **Isolation notice:** {DIAGNOSTIC_ISOLATION_NOTE}",
            "",
            "## Operator design",
            "- PySpark 3.5 `GroupedData.applyInPandasWithState` keyed by `station_id`.",
            "- State struct: `(last_value, last_event_epoch_ms, flatline_count, reading_count, ewma_value, spike_flag)`.",
            f"- Timeout: `{timeout_mode}` (`{timeout_seconds}` s).",
            f"- Checkpoint location: `{checkpoint_dir}` (restarting against the same checkpoint restores per-station state).",
            "",
            "## Observed state metrics",
            f"- Micro-batches executed: `{state_metrics['microBatches']}`",
            f"- Stations emitted: `{len(latest_states)}`",
            f"- State store rows (`numRowsTotal`): `{state_metrics['numRowsTotal']}`",
            f"- State store memory (`stateMemory` / `memoryUsedBytes`): `{state_metrics['stateMemory']}` bytes",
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
        "demo": "stateful",
        "run_dir": run_dir,
        "checkpoint_dir": checkpoint_dir,
        "files": files,
        "latest_states": latest_states,
        "emitted_batches": emitted_batches,
        "state_metrics": state_metrics,
        "timings": timings,
        "progress": progress,
    }
