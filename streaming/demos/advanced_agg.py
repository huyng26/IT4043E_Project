"""Demo 6: Advanced aggregation extras on product Parquet.

Covers the remaining advanced aggregation items on product Parquet:

1. Approximate percentiles (``percentile_approx`` at p50, p90, p95, p99 with
   configurable accuracy, default ``10000``) per station.
2. Multi-dimensional subtotals via ``rollup("domain", "station_id", "day")``
   and ``cube("domain", "station_id", "day")`` with ``grouping_id`` / ``grouping``
   flags (shows Spark's ``Expand`` + ``HashAggregate`` physical operators).
3. Rolling 24-hour mean and standard deviation using
   ``Window.partitionBy("station_id").orderBy("epoch").rangeBetween(-23*3600, 0)``,
   so missing hours never stretch the time span past 24 calendar hours.

Note on Pivot / Unpivot
-----------------------
Weather variable unpivot (``explode``) and pivot into wide variable columns are
already implemented in the authoritative batch pipeline at
``streaming/spark_products.py`` (``weather_long`` and ``weather_wide``). This
demo intentionally references those functions instead of duplicating them.
"""

import time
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
PERCENTILES = (0.5, 0.9, 0.95, 0.99)
PIVOT_REFERENCE = (
    "Pivot and unpivot already exist in streaming/spark_products.py "
    "(weather_long unpivots variables via explode; weather_wide pivots usable "
    "variables with .groupBy(...).pivot('name', sorted(WEATHER_UNITS))). "
    "Not duplicated here."
)


def station_percentiles(df: Any, *, accuracy: int = 10000) -> Any:
    """Compute approximate p50/p90/p95/p99 PM2.5 percentiles per station."""
    from pyspark.sql import functions as F

    pm25_usable = df.where(
        (F.coalesce(F.col("domain"), F.lit("pm25")) == "pm25")
        & F.col("station_id").isNotNull()
        & F.col("value_ug_m3").isNotNull()
        & ~F.isnan(F.col("value_ug_m3"))
        & F.coalesce(F.col("usable"), F.lit(True))
    )
    return (
        pm25_usable.groupBy("station_id")
        .agg(
            F.count("value_ug_m3").alias("usable_hours"),
            F.avg("value_ug_m3").alias("mean_pm25"),
            F.stddev_samp("value_ug_m3").alias("stddev_pm25"),
            F.percentile_approx("value_ug_m3", list(PERCENTILES), int(accuracy)).alias(
                "_percentiles"
            ),
        )
        .select(
            "station_id",
            "usable_hours",
            "mean_pm25",
            "stddev_pm25",
            F.col("_percentiles")[0].alias("p50_pm25"),
            F.col("_percentiles")[1].alias("p90_pm25"),
            F.col("_percentiles")[2].alias("p95_pm25"),
            F.col("_percentiles")[3].alias("p99_pm25"),
        )
    )


def rollup_station_day_domain(df: Any) -> Any:
    """Hierarchical rollup subtotals over ``(domain, station_id, day)``."""
    from pyspark.sql import functions as F

    return (
        df.where(F.col("domain").isNotNull())
        .rollup("domain", "station_id", "day")
        .agg(
            F.grouping_id("domain", "station_id", "day").alias("grouping_id"),
            F.grouping("domain").alias("is_domain_subtotal"),
            F.grouping("station_id").alias("is_station_subtotal"),
            F.grouping("day").alias("is_day_subtotal"),
            F.count("*").alias("row_count"),
            F.sum(F.when(F.col("usable"), 1).otherwise(0)).alias("usable_count"),
            F.avg(F.when(F.col("usable"), F.col("value_ug_m3"))).alias("mean_pm25"),
            F.max(F.when(F.col("usable"), F.col("value_ug_m3"))).alias("max_pm25"),
        )
    )


def cube_station_day_domain(df: Any) -> Any:
    """Full 2^3 cube over ``(domain, station_id, day)`` including cross-station daily totals."""
    from pyspark.sql import functions as F

    return (
        df.where(F.col("domain").isNotNull())
        .cube("domain", "station_id", "day")
        .agg(
            F.grouping_id("domain", "station_id", "day").alias("grouping_id"),
            F.grouping("domain").alias("is_domain_subtotal"),
            F.grouping("station_id").alias("is_station_subtotal"),
            F.grouping("day").alias("is_day_subtotal"),
            F.count("*").alias("row_count"),
            F.sum(F.when(F.col("usable"), 1).otherwise(0)).alias("usable_count"),
            F.avg(F.when(F.col("usable"), F.col("value_ug_m3"))).alias("mean_pm25"),
            F.max(F.when(F.col("usable"), F.col("value_ug_m3"))).alias("max_pm25"),
        )
    )


def rolling_24h_mean_std(df: Any) -> Any:
    """Rolling 24-hour mean and standard deviation using time-based ``rangeBetween``."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w24 = Window.partitionBy("station_id").orderBy("epoch").rangeBetween(-23 * HOUR_SECONDS, 0)
    pm25_only = df.where(
        (F.coalesce(F.col("domain"), F.lit("pm25")) == "pm25")
        & F.col("station_id").isNotNull()
        & F.col("hour_start").isNotNull()
    )
    return (
        pm25_only.withColumn("epoch", F.unix_timestamp(F.to_timestamp("hour_start")))
        .withColumn("rolling_24h_mean", F.avg("value_ug_m3").over(w24))
        .withColumn("rolling_24h_std", F.stddev_samp("value_ug_m3").over(w24))
        .withColumn("rolling_24h_pop_std", F.stddev_pop("value_ug_m3").over(w24))
        .withColumn("rolling_24h_hours", F.count("value_ug_m3").over(w24))
        .drop("epoch")
    )


def run_advanced_agg_demo(
    spark: Any,
    *,
    source: str,
    output_root: str,
    run_id: str | None = None,
    source_format: str = "auto",
    percentile_accuracy: int = 10000,
) -> dict[str, Any]:
    """Run approximate percentiles, rollup, cube, and rolling 24h mean/std on product data."""
    from pyspark.storagelevel import StorageLevel

    run_ts = validate_safe_name(run_id or default_run_id(), "run_id")
    run_dir = join_uri(output_root, "advanced-agg", run_ts)

    base_df, resolved_fmt = read_product_frame(spark, source=source, source_format=source_format)
    cached = base_df.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        input_rows = cached.count()

        t0 = time.perf_counter()
        pct_df = station_percentiles(cached, accuracy=percentile_accuracy)
        pct_plan = format_plan(pct_df)
        pct_rows = [row.asDict(recursive=True) for row in pct_df.orderBy("station_id").collect()]
        pct_elapsed = round(time.perf_counter() - t0, 4)

        t1 = time.perf_counter()
        rollup_df = rollup_station_day_domain(cached)
        rollup_plan = format_plan(rollup_df)
        rollup_count = rollup_df.count()
        rollup_sample = [
            row.asDict(recursive=True)
            for row in rollup_df.orderBy("grouping_id", "domain", "station_id", "day")
            .limit(40)
            .collect()
        ]
        rollup_elapsed = round(time.perf_counter() - t1, 4)

        t2 = time.perf_counter()
        cube_df = cube_station_day_domain(cached)
        cube_plan = format_plan(cube_df)
        cube_count = cube_df.count()
        cube_sample = [
            row.asDict(recursive=True)
            for row in cube_df.orderBy("grouping_id", "domain", "station_id", "day")
            .limit(40)
            .collect()
        ]
        cube_elapsed = round(time.perf_counter() - t2, 4)

        t3 = time.perf_counter()
        rolling_df = rolling_24h_mean_std(cached)
        rolling_plan = format_plan(rolling_df)
        rolling_count = rolling_df.count()
        rolling_sample = [
            row.asDict(recursive=True)
            for row in rolling_df.select(
                "station_id",
                "hour_start",
                "value_ug_m3",
                "rolling_24h_mean",
                "rolling_24h_std",
                "rolling_24h_pop_std",
                "rolling_24h_hours",
            )
            .orderBy("station_id", "hour_start")
            .limit(30)
            .collect()
        ]
        rolling_elapsed = round(time.perf_counter() - t3, 4)
    finally:
        cached.unpersist()

    combined_plan = "\n\n".join(
        [
            "=== percentile_approx (p50, p90, p95, p99) ===",
            pct_plan,
            "=== rollup(domain, station_id, day) ===",
            rollup_plan,
            "=== cube(domain, station_id, day) ===",
            cube_plan,
            "=== Window rolling 24h mean/std (rangeBetween -23h..0) ===",
            rolling_plan,
        ]
    )
    timings = {
        "demo": "advanced-agg",
        "run_id": run_ts,
        "source": source,
        "source_format": resolved_fmt,
        "input_rows": input_rows,
        "percentile_accuracy": int(percentile_accuracy),
        "station_percentile_rows": len(pct_rows),
        "rollup_rows": rollup_count,
        "cube_rows": cube_count,
        "rolling_24h_rows": rolling_count,
        "elapsed_seconds": {
            "percentile_approx": pct_elapsed,
            "rollup": rollup_elapsed,
            "cube": cube_elapsed,
            "rolling_24h_window": rolling_elapsed,
        },
        "total_elapsed_seconds": round(
            pct_elapsed + rollup_elapsed + cube_elapsed + rolling_elapsed, 4
        ),
        "has_expand_in_rollup_plan": "Expand" in rollup_plan,
        "has_expand_in_cube_plan": "Expand" in cube_plan,
        "has_window_in_rolling_plan": "Window" in rolling_plan,
        "pivot_reference": PIVOT_REFERENCE,
    }
    sample = {
        "demo": "advanced-agg",
        "run_id": run_ts,
        "pivot_reference": PIVOT_REFERENCE,
        "percentiles": pct_rows,
        "rollup_sample": rollup_sample,
        "cube_sample": cube_sample,
        "rolling_24h_sample": rolling_sample,
    }
    readme = "\n".join(
        [
            f"# Advanced Aggregations Extras Demo (`{run_ts}`)",
            "",
            "## Operations demonstrated",
            f"1. **`percentile_approx`** (`p50, p90, p95, p99`, accuracy=`{percentile_accuracy}`): `{len(pct_rows)}` stations in `{pct_elapsed:.4f}` s.",
            f"2. **`rollup(domain, station_id, day)`**: `{rollup_count}` rows with `grouping_id` in `{rollup_elapsed:.4f}` s (`Expand` in plan: `{timings['has_expand_in_rollup_plan']}`).",
            f"3. **`cube(domain, station_id, day)`**: `{cube_count}` rows covering all $2^3$ grouping sets in `{cube_elapsed:.4f}` s (`Expand` in plan: `{timings['has_expand_in_cube_plan']}`).",
            f"4. **Rolling 24h `Window` (`rangeBetween(-23h, 0)`)** mean + sample/population std: `{rolling_count}` rows in `{rolling_elapsed:.4f}` s (`Window` in plan: `{timings['has_window_in_rolling_plan']}`).",
            "",
            "## Pivot / Unpivot reference",
            PIVOT_REFERENCE,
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
        "demo": "advanced-agg",
        "run_dir": run_dir,
        "files": files,
        "timings": timings,
        "sample": sample,
        "plans": {
            "percentiles": pct_plan,
            "rollup": rollup_plan,
            "cube": cube_plan,
            "rolling": rolling_plan,
        },
    }
