"""Past-only PM2.5 history and data-quality features as Spark window functions (P7.1).

One row per station-hour ``H`` describes the **forecast origin** ``O = H + 1 h``: the
hour that starts at ``H`` has just ended, so its product is the freshest value that
exists at ``O`` and nothing with ``hour_start > H`` is touched. Every window is a
``rangeBetween`` on epoch seconds ending at the current row, so a missing hour never
shifts a lag (``lag()`` would silently take an older hour) and the frames reach no
further than the row itself. Measured history is never interpolated: a missing hour
is a null plus a coverage/missing feature.

Lag ``k`` is the value of the hour starting at ``O - k h`` (lag 1 = the last complete
hour, which is also the persistence baseline).
"""

from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ml.common import HOUR

LAGS = (1, 3, 6, 12, 24, 48)
ROLLING_HOURS = (3, 6, 24)
AGE_LOOKBACK_HOURS = 48

LAG_FEATURES = [f"pm25_lag_{k}" for k in LAGS]
ROLLING_FEATURES = [
    f"pm25_{stat}_{w}h" for w in ROLLING_HOURS for stat in ("mean", "std")
]
QUALITY_FEATURES = (
    [f"pm25_cov_{w}h" for w in ROLLING_HOURS]
    + ["pm25_last_missing", "pm25_age_hours", "pm25_flagged_24h", "pm25_warned_24h",
       "pm25_last_coverage"]
)
HISTORY_FEATURES = LAG_FEATURES + ROLLING_FEATURES + QUALITY_FEATURES


def epoch(column: str) -> Any:
    """Epoch seconds of a fixed-width UTC product time (session time zone is UTC)."""
    return F.unix_timestamp(F.to_timestamp(column))


def history_features(pm25: DataFrame, grid: DataFrame) -> DataFrame:
    """History and quality features of every ``(station_id, hour_epoch)`` in ``grid``.

    ``pm25`` is the ``pm25_hourly`` product (``hour_start``, ``value_ug_m3``,
    ``coverage``, ``quality_flags``, ``warnings``); unusable hours have a null value and
    hours with no observation have no row at all. ``grid`` holds the hours ``H`` to
    describe. Its rows are unioned into the series as empty placeholders, so an hour
    with no product still yields a row (null lag, missing flag) and every window
    stays an exact time range. Aggregates therefore ignore the placeholders' nulls and
    pick a lag with ``max`` over its single-hour frame.
    """
    real = pm25.select(
        "station_id",
        epoch("hour_start").alias("hour_epoch"),
        F.col("value_ug_m3").alias("value"),
        F.when(F.size("quality_flags") > 0, 1).otherwise(0).alias("flagged"),
        F.when(F.size("warnings") > 0, 1).otherwise(0).alias("warned"),
        F.col("coverage").alias("coverage"),
        F.lit(False).alias("wanted"),
    )
    placeholders = grid.select(
        "station_id", F.col("hour_epoch").cast("long").alias("hour_epoch"),
        F.lit(None).cast("double").alias("value"), F.lit(0).alias("flagged"),
        F.lit(0).alias("warned"), F.lit(None).cast("double").alias("coverage"),
        F.lit(True).alias("wanted"))
    series = Window.partitionBy("station_id").orderBy("hour_epoch")

    def back(hours: int) -> Any:
        """Rows in the ``hours`` hours up to and including this one."""
        return series.rangeBetween(-(hours - 1) * HOUR, 0)

    def exactly(hours_back: int) -> Any:
        return series.rangeBetween(-hours_back * HOUR, -hours_back * HOUR)

    columns: dict[str, Any] = {}
    for k in LAGS:
        columns[f"pm25_lag_{k}"] = F.max("value").over(exactly(k - 1))
    for w in ROLLING_HOURS:
        columns[f"pm25_mean_{w}h"] = F.avg("value").over(back(w))
        columns[f"pm25_std_{w}h"] = F.stddev_samp("value").over(back(w))
        columns[f"pm25_cov_{w}h"] = F.count("value").over(back(w)) / F.lit(float(w))
    last_valid = F.max(F.when(F.col("value").isNotNull(), F.col("hour_epoch"))).over(
        back(AGE_LOOKBACK_HOURS))
    columns["pm25_age_hours"] = (F.col("hour_epoch") - last_valid) / F.lit(float(HOUR))
    columns["pm25_flagged_24h"] = F.sum("flagged").over(back(24)).cast("double")
    columns["pm25_warned_24h"] = F.sum("warned").over(back(24)).cast("double")
    columns["pm25_last_coverage"] = F.max("coverage").over(exactly(0))
    frame = real.unionByName(placeholders).select(
        "station_id", "hour_epoch", "wanted",
        *(expression.alias(name) for name, expression in columns.items()))
    return (
        frame.where("wanted")
        .withColumn("pm25_last_missing",
                    F.when(F.col("pm25_lag_1").isNull(), 1.0).otherwise(0.0))
        .select("station_id", "hour_epoch", *HISTORY_FEATURES)
    )
