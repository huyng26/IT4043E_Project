"""Demo 4: Custom UDFs for business logic — vectorized ``pandas_udf`` vs native Spark.

Implements identical PM2.5 quality classification (air quality band + usability
flag from canonical ``disposition``, ``value`` / ``value_ug_m3``, and
``quality_flags``) three ways:

1. Pure-Python reference (``classify_pm25_record``) for unit tests.
2. Vectorized PySpark ``pandas_udf`` (``classify_with_pandas_udf``) — shows
   ``ArrowEvalPython`` in the formatted physical plan.
3. Native Catalyst/Tungsten Spark SQL expressions (``classify_with_native_expr``)
   — zero Python serialization overhead.

The comparison job verifies exact output parity between both Spark paths,
benchmarks repeated runs, and saves both formatted physical plans.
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

# Diagnostic PM2.5 breakpoints (ug/m3, US EPA 24h-equivalent bands).
PM25_BAND_THRESHOLDS: tuple[tuple[float, str], ...] = (
    (12.0, "good"),
    (35.4, "moderate"),
    (55.4, "unhealthy_sensitive"),
    (150.4, "unhealthy"),
    (250.4, "very_unhealthy"),
)


def classify_pm25_record(
    disposition: str | None,
    value: float | None,
    quality_flags: Sequence[str] | None,
) -> tuple[str, bool]:
    """Pure-Python reference for PM2.5 quality band and usability classification.

    Returns ``(pm25_band, is_usable)``.
    """
    accepted = disposition == "accepted"
    if not accepted:
        return ("quarantined", False)

    has_flags = quality_flags is not None and len(quality_flags) > 0
    valid_value = (
        value is not None
        and not isinstance(value, bool)
        and math.isfinite(float(value))
        and float(value) >= 0.0
    )
    if has_flags or not valid_value:
        return ("unusable", False)

    numeric = float(value)
    for upper, band in PM25_BAND_THRESHOLDS:
        if numeric <= upper:
            return (band, True)
    return ("hazardous", True)


def build_classify_pandas_udf():
    """Return a vectorized ``pandas_udf`` producing ``struct<pm25_band, is_usable>``."""
    import numpy as np
    import pandas as pd
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    # Fields must be nullable: Arrow hands pandas struct columns back as nullable, and
    # Spark 3.5 fails the task when the returned schema differs from the declared one
    # ("Invalid schema from pandas_udf"). The function never returns nulls.
    schema = T.StructType(
        [
            T.StructField("pm25_band", T.StringType(), True),
            T.StructField("is_usable", T.BooleanType(), True),
        ]
    )

    def _has_flags(item: Any) -> bool:
        if item is None or isinstance(item, float):
            return False
        return len(item) > 0

    @F.pandas_udf(schema)
    def classify_pm25_pandas_udf(
        disposition: pd.Series,
        value: pd.Series,
        quality_flags: pd.Series,
    ) -> pd.DataFrame:
        n = len(disposition)
        if n == 0:
            return pd.DataFrame(
                {
                    "pm25_band": pd.Series([], dtype="object"),
                    "is_usable": pd.Series([], dtype="bool"),
                }
            )
        accepted = disposition.fillna("").astype(str).to_numpy() == "accepted"
        vals = pd.to_numeric(value, errors="coerce").to_numpy(dtype=np.float64)
        finite_nonneg = np.isfinite(vals) & (vals >= 0.0)
        flagged = np.fromiter(
            (_has_flags(x) for x in quality_flags.tolist()),
            dtype=bool,
            count=n,
        )
        usable = accepted & finite_nonneg & (~flagged)
        bands = np.select(
            [
                ~accepted,
                ~usable,
                vals <= 12.0,
                vals <= 35.4,
                vals <= 55.4,
                vals <= 150.4,
                vals <= 250.4,
            ],
            [
                "quarantined",
                "unusable",
                "good",
                "moderate",
                "unhealthy_sensitive",
                "unhealthy",
                "very_unhealthy",
            ],
            default="hazardous",
        )
        return pd.DataFrame(
            {
                "pm25_band": pd.Series(bands.tolist(), dtype="object"),
                "is_usable": pd.Series(usable, dtype="bool"),
            }
        )

    return classify_pm25_pandas_udf


def classify_with_pandas_udf(
    df: Any,
    *,
    disposition_col: str = "disposition",
    value_col: str = "value_ug_m3",
    flags_col: str = "quality_flags",
) -> Any:
    """Append ``pm25_band`` and ``is_usable`` via vectorized ``pandas_udf``."""
    from pyspark.sql import functions as F

    udf_fn = build_classify_pandas_udf()
    return (
        df.withColumn(
            "_classification",
            udf_fn(F.col(disposition_col), F.col(value_col), F.col(flags_col)),
        )
        .withColumn("pm25_band", F.col("_classification.pm25_band"))
        .withColumn("is_usable", F.col("_classification.is_usable"))
        .drop("_classification")
    )


def classify_with_native_expr(
    df: Any,
    *,
    disposition_col: str = "disposition",
    value_col: str = "value_ug_m3",
    flags_col: str = "quality_flags",
) -> Any:
    """Append identical ``pm25_band`` and ``is_usable`` via native Spark expressions."""
    from pyspark.sql import functions as F

    val = F.col(value_col).cast("double")
    accepted = F.col(disposition_col).eqNullSafe(F.lit("accepted"))
    valid_val = (
        val.isNotNull()
        & ~F.isnan(val)
        & (val != F.lit(float("inf")))
        & (val != F.lit(float("-inf")))
        & (val >= F.lit(0.0))
    )
    no_flags = F.col(flags_col).isNull() | (F.size(F.col(flags_col)) == 0)
    is_usable = accepted & valid_val & no_flags
    pm25_band = (
        F.when(~accepted, F.lit("quarantined"))
        .when(~is_usable, F.lit("unusable"))
        .when(val <= 12.0, F.lit("good"))
        .when(val <= 35.4, F.lit("moderate"))
        .when(val <= 55.4, F.lit("unhealthy_sensitive"))
        .when(val <= 150.4, F.lit("unhealthy"))
        .when(val <= 250.4, F.lit("very_unhealthy"))
        .otherwise(F.lit("hazardous"))
    )
    return df.withColumn("pm25_band", pm25_band).withColumn("is_usable", is_usable)


def _time_classification(classified_df: Any, repeats: int) -> tuple[list[float], dict[str, int]]:
    """Evaluate classification by aggregating computed columns (prevents Catalyst pruning)."""
    summary_df = classified_df.groupBy("pm25_band", "is_usable").count()
    # Warmup pass
    rows = summary_df.collect()
    counts = {f"{r['pm25_band']}|usable={r['is_usable']}": int(r["count"]) for r in rows}
    durations: list[float] = []
    for _ in range(max(1, repeats)):
        t0 = time.perf_counter()
        summary_df.collect()
        durations.append(round(time.perf_counter() - t0, 4))
    return durations, dict(sorted(counts.items()))


def run_udfs_demo(
    spark: Any,
    *,
    source: str,
    output_root: str,
    run_id: str | None = None,
    source_format: str = "auto",
    repeats: int = 3,
) -> dict[str, Any]:
    """Compare vectorized ``pandas_udf`` vs native Spark expressions on product/decision data."""
    from pyspark.storagelevel import StorageLevel

    run_ts = validate_safe_name(run_id or default_run_id(), "run_id")
    run_dir = join_uri(output_root, "udfs", run_ts)

    base_df, resolved_fmt = read_product_frame(spark, source=source, source_format=source_format)
    cached = base_df.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        input_rows = cached.count()
        udf_df = classify_with_pandas_udf(cached)
        native_df = classify_with_native_expr(cached)

        udf_summary_df = udf_df.groupBy("pm25_band", "is_usable").count()
        native_summary_df = native_df.groupBy("pm25_band", "is_usable").count()

        udf_plan = format_plan(udf_summary_df)
        native_plan = format_plan(native_summary_df)

        udf_times, udf_counts = _time_classification(udf_df, repeats=repeats)
        native_times, native_counts = _time_classification(native_df, repeats=repeats)
        parity_match = udf_counts == native_counts

        sample_rows = [
            row.asDict(recursive=True)
            for row in udf_df.select(
                "station_id",
                "hour_start",
                "disposition",
                "value_ug_m3",
                "quality_flags",
                "pm25_band",
                "is_usable",
            )
            .orderBy("station_id", "hour_start")
            .limit(20)
            .collect()
        ]
    finally:
        cached.unpersist()

    udf_mean = round(sum(udf_times) / len(udf_times), 4)
    native_mean = round(sum(native_times) / len(native_times), 4)
    speedup = round(udf_mean / native_mean, 3) if native_mean > 0 else None

    combined_plan = "\n\n".join(
        [
            "=== pandas_udf (vectorized ArrowEvalPython) ===",
            udf_plan,
            "=== native_spark (Catalyst expressions) ===",
            native_plan,
        ]
    )
    timings = {
        "demo": "udfs",
        "run_id": run_ts,
        "source": source,
        "source_format": resolved_fmt,
        "input_rows": input_rows,
        "repeats": max(1, repeats),
        "pandas_udf_seconds": udf_times,
        "native_spark_seconds": native_times,
        "pandas_udf_mean_seconds": udf_mean,
        "native_spark_mean_seconds": native_mean,
        "native_over_udf_speedup": speedup,
        "parity_match": parity_match,
        "has_arrow_eval_python_in_udf_plan": "ArrowEvalPython" in udf_plan,
        "has_python_eval_in_native_plan": (
            "ArrowEvalPython" in native_plan or "BatchEvalPython" in native_plan
        ),
    }
    sample = {
        "demo": "udfs",
        "run_id": run_ts,
        "parity_match": parity_match,
        "pandas_udf_band_counts": udf_counts,
        "native_spark_band_counts": native_counts,
        "sample_rows": sample_rows,
    }
    readme = "\n".join(
        [
            f"# Custom UDFs (`pandas_udf`) vs Native Spark Expressions (`{run_ts}`)",
            "",
            "## What this demonstrates",
            "- Business logic: PM2.5 air quality band (`good`, `moderate`, `unhealthy_sensitive`, `unhealthy`, `very_unhealthy`, `hazardous`, `unusable`, `quarantined`) + `is_usable` flag.",
            "- Vectorized `pandas_udf` produces an `ArrowEvalPython` physical operator (Arrow batch IPC between JVM and Python).",
            "- Native Spark SQL expressions stay entirely inside Catalyst/Tungsten whole-stage codegen.",
            "",
            "## Results",
            f"- Input rows: `{input_rows}`",
            f"- Parity (`pandas_udf` == `native_spark`): `{parity_match}`",
            f"- `pandas_udf` mean ({max(1, repeats)} runs): `{udf_mean:.4f}` s",
            f"- `native_spark` mean ({max(1, repeats)} runs): `{native_mean:.4f}` s",
            f"- Relative ratio (`udf / native`): `{speedup}`x",
            f"- `ArrowEvalPython` present in UDF plan: `{timings['has_arrow_eval_python_in_udf_plan']}`",
            f"- Python eval node in native plan: `{timings['has_python_eval_in_native_plan']}`",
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
        "demo": "udfs",
        "run_dir": run_dir,
        "files": files,
        "timings": timings,
        "sample": sample,
        "udf_plan": udf_plan,
        "native_plan": native_plan,
    }
