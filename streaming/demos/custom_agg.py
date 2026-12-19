"""Demo 5: Custom aggregation function — coverage-weighted PM2.5 ``pandas_udf``.

Implements a grouped-aggregate ``pandas_udf`` (``Series, Series -> float``)
computing the coverage-weighted PM2.5 mean:

    cw_pm25 = sum(value_i * coverage_i) / sum(coverage_i)

over rows where both ``value_i`` and ``coverage_i`` are finite and
``coverage_i > 0``. Returns SQL ``NULL`` (``None``) when no valid weighted rows
exist.

Demonstrates the same custom aggregate in TWO contexts:
1. ``groupBy("station_id", "day").agg(coverage_weighted_pm25_udf(...))``
   (physical plan node: ``AggregateInPandas``).
2. ``Window.partitionBy("station_id").orderBy("epoch").rangeBetween(-23*3600, 0)``
   via ``coverage_weighted_pm25_udf(...).over(window)``
   (physical plan node: ``WindowInPandas``).

Memory bound per group
----------------------
Grouped-aggregate ``pandas_udf`` does not perform partial (map-side) aggregation:
Spark materializes all rows for each group into executor Arrow/Pandas buffers
before invoking Python.
- For ``groupBy("station_id", "day")``: at most 24 hourly rows per group
  (~384 bytes of float64 payload plus Arrow/Pandas header overhead).
- For ``Window.partitionBy("station_id")``: one full station partition is
  buffered in executor memory (e.g., 30 days = 720 hourly rows ≈ 12 KiB;
  1 year = 8,760 rows ≈ 140 KiB per station), safely bounded within our
  3 GiB executor memory budget. Never use an unpartitioned global window.
"""

import math
import time
from collections.abc import Sequence
from typing import Any

from streaming.demos.common import (
    default_run_id,
    format_plan,
    join_uri,
    read_product_frame,
    validate_safe_name,
    write_evidence_bundle,
)

HOUR_SECONDS = 3600

MEMORY_BOUND_NOTE = (
    "Grouped-aggregate pandas_udf performs no partial/map-side aggregation; all rows "
    "per group are buffered in executor memory as Arrow/Pandas Series. Grouping by "
    "(station_id, day) bounds each group to <=24 hourly rows (<1 KiB payload). "
    "Window partitioning by station_id bounds each partition to one station's hourly "
    "history (~720 rows / ~12 KiB per 30 days), well within the 3 GiB executor envelope."
)


def coverage_weighted_pm25(
    values: Sequence[float | None],
    coverages: Sequence[float | None],
) -> float | None:
    """Pure-Python reference for the coverage-weighted PM2.5 mean."""
    if len(values) != len(coverages):
        raise ValueError("values and coverages must have the same length")
    weighted_terms: list[float] = []
    weight_terms: list[float] = []
    for value, coverage in zip(values, coverages):
        if value is None or coverage is None:
            continue
        if isinstance(value, bool) or isinstance(coverage, bool):
            continue
        v = float(value)
        c = float(coverage)
        if not (math.isfinite(v) and math.isfinite(c)) or c <= 0.0:
            continue
        weighted_terms.append(v * c)
        weight_terms.append(c)
    total_weight = math.fsum(weight_terms)
    if total_weight <= 0.0:
        return None
    return math.fsum(weighted_terms) / total_weight


def build_coverage_weighted_udf():
    """Build the grouped-aggregate ``pandas_udf`` (Series, Series -> float).

    Note: return annotation is plain ``float`` (not ``Union`` / ``Optional``)
    so PySpark 3.5 ``infer_eval_type`` selects ``SQL_GROUPED_AGG_PANDAS_UDF``.
    Returning ``None`` at runtime maps cleanly to SQL ``NULL``.
    """
    import numpy as np
    import pandas as pd
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    @F.pandas_udf(T.DoubleType())
    def coverage_weighted_pm25_udf(
        values: pd.Series,
        coverages: pd.Series,
    ) -> float:
        if len(values) == 0:
            return None  # type: ignore[return-value]
        vals = pd.to_numeric(values, errors="coerce").to_numpy(dtype=np.float64)
        covs = pd.to_numeric(coverages, errors="coerce").to_numpy(dtype=np.float64)
        mask = np.isfinite(vals) & np.isfinite(covs) & (covs > 0.0)
        if not np.any(mask):
            return None  # type: ignore[return-value]
        total_weight = float(np.sum(covs[mask]))
        if total_weight <= 0.0:
            return None  # type: ignore[return-value]
        return float(np.sum(vals[mask] * covs[mask]) / total_weight)

    return coverage_weighted_pm25_udf


def daily_coverage_weighted_pm25(df: Any) -> Any:
    """Apply the custom grouped-aggregate ``pandas_udf`` per ``(station_id, day)``."""
    from pyspark.sql import functions as F

    cw_udf = build_coverage_weighted_udf()
    pm25_only = df.where(
        (F.coalesce(F.col("domain"), F.lit("pm25")) == "pm25")
        & F.col("station_id").isNotNull()
        & F.col("day").isNotNull()
    )
    keys = ["station_id", "day"]
    # Spark rejects a grouped-aggregate pandas_udf in the same agg() as built-in
    # aggregates (INVALID_PANDAS_UDF_PLACEMENT), so compute the two separately on the
    # same groups and join them back on the group key.
    weighted = pm25_only.groupBy(*keys).agg(
        cw_udf(F.col("value_ug_m3"), F.col("coverage")).alias("cw_pm25_day"),
    )
    native = pm25_only.groupBy(*keys).agg(
        F.avg("value_ug_m3").alias("unweighted_mean_pm25"),
        F.avg("coverage").alias("mean_coverage"),
        F.count("value_ug_m3").alias("usable_hours"),
    )
    return weighted.join(native, keys)


def rolling_window_coverage_weighted_pm25(df: Any, *, window_hours: int = 24) -> Any:
    """Apply the same custom aggregate ``pandas_udf`` over a rolling ``rangeBetween`` window."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    cw_udf = build_coverage_weighted_udf()
    span = max(1, int(window_hours) - 1) * HOUR_SECONDS
    station_window = (
        Window.partitionBy("station_id").orderBy("epoch").rangeBetween(-span, 0)
    )
    pm25_only = df.where(
        (F.coalesce(F.col("domain"), F.lit("pm25")) == "pm25")
        & F.col("station_id").isNotNull()
        & F.col("hour_start").isNotNull()
    )
    return (
        pm25_only.withColumn("epoch", F.unix_timestamp(F.to_timestamp("hour_start")))
        .withColumn(
            "cw_pm25_rolling_24h",
            cw_udf(F.col("value_ug_m3"), F.col("coverage")).over(station_window),
        )
        .withColumn(
            "unweighted_rolling_24h",
            F.avg("value_ug_m3").over(station_window),
        )
        .drop("epoch")
    )


def run_custom_agg_demo(
    spark: Any,
    *,
    source: str,
    output_root: str,
    run_id: str | None = None,
    source_format: str = "auto",
) -> dict[str, Any]:
    """Run the grouped-aggregate ``pandas_udf`` demo in both ``groupBy`` and ``Window`` modes."""
    from pyspark.storagelevel import StorageLevel

    run_ts = validate_safe_name(run_id or default_run_id(), "run_id")
    run_dir = join_uri(output_root, "custom-agg", run_ts)

    base_df, resolved_fmt = read_product_frame(spark, source=source, source_format=source_format)
    cached = base_df.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        input_rows = cached.count()

        t0 = time.perf_counter()
        daily_df = daily_coverage_weighted_pm25(cached)
        daily_plan = format_plan(daily_df)
        daily_rows = [
            row.asDict(recursive=True)
            for row in daily_df.orderBy("station_id", "day").limit(50).collect()
        ]
        daily_count = daily_df.count()
        daily_elapsed = round(time.perf_counter() - t0, 4)

        t1 = time.perf_counter()
        window_df = rolling_window_coverage_weighted_pm25(cached)
        window_plan = format_plan(window_df)
        window_rows = [
            row.asDict(recursive=True)
            for row in window_df.select(
                "station_id",
                "hour_start",
                "value_ug_m3",
                "coverage",
                "cw_pm25_rolling_24h",
                "unweighted_rolling_24h",
            )
            .orderBy("station_id", "hour_start")
            .limit(30)
            .collect()
        ]
        window_count = window_df.count()
        window_elapsed = round(time.perf_counter() - t1, 4)
    finally:
        cached.unpersist()

    combined_plan = "\n\n".join(
        [
            "=== groupBy(station_id, day).agg(coverage_weighted_pm25_udf) ===",
            daily_plan,
            "=== Window.partitionBy(station_id).orderBy(epoch).rangeBetween(-23h, 0) ===",
            window_plan,
        ]
    )
    timings = {
        "demo": "custom-agg",
        "run_id": run_ts,
        "source": source,
        "source_format": resolved_fmt,
        "input_rows": input_rows,
        "daily_groups": daily_count,
        "window_rows": window_count,
        "groupby_elapsed_seconds": daily_elapsed,
        "window_elapsed_seconds": window_elapsed,
        "total_elapsed_seconds": round(daily_elapsed + window_elapsed, 4),
        "has_aggregate_in_pandas": "AggregateInPandas" in daily_plan,
        "has_window_in_pandas": "WindowInPandas" in window_plan,
        "memory_bound_note": MEMORY_BOUND_NOTE,
    }
    sample = {
        "demo": "custom-agg",
        "run_id": run_ts,
        "memory_bound_note": MEMORY_BOUND_NOTE,
        "daily_sample": daily_rows,
        "window_sample": window_rows,
    }
    readme = "\n".join(
        [
            f"# Custom Aggregation Function Demo (`coverage_weighted_pm25_udf`, `{run_ts}`)",
            "",
            "## Formula",
            "`cw_pm25 = sum(value_i * coverage_i) / sum(coverage_i)` over rows with finite `value_i` and `coverage_i > 0` (SQL `NULL` when no weighted rows exist).",
            "",
            "## Usages demonstrated",
            f"1. `groupBy('station_id', 'day').agg(...)`: `{daily_count}` station-day groups in `{daily_elapsed:.4f}` s (`AggregateInPandas` in plan: `{timings['has_aggregate_in_pandas']}`).",
            f"2. `Window.partitionBy('station_id').orderBy('epoch').rangeBetween(-23h, 0)`: `{window_count}` rows in `{window_elapsed:.4f}` s (`WindowInPandas` in plan: `{timings['has_window_in_pandas']}`).",
            "",
            "## Memory bound per group",
            MEMORY_BOUND_NOTE,
        ]
    )
    files = write_evidence_bundle(
        spark,
        run_dir,
        plan=combined_plan,
        timings=timings,
        readme=readme,
        result_sample=sample,
    )
    return {
        "demo": "custom-agg",
        "run_dir": run_dir,
        "files": files,
        "timings": timings,
        "sample": sample,
        "daily_plan": daily_plan,
        "window_plan": window_plan,
    }
