"""Forecast feature pipeline: window features, a multi-join plan, time-series statistics.

    python -m ml.features --products <batch generation dir> --mapping-file <mapping.json> \\
        [--catalog-file <catalog.json>] --output <features root>/<feature_version> \\
        --origins 2026-03-01T00:00Z/2026-03-20T00:00Z[/STEP_HOURS]

Input: the Parquet tables ``pm25_hourly`` and ``weather`` that ``streaming.quality_batch``
writes below ``<output-path>/<scope>/<run>/<rule>/<generation>/``, plus the frozen
station-weather mapping (and optionally the coverage catalog) that the batch also reads.

The unit is one example per ``(station, origin, horizon)``. An origin ``O`` is a whole
UTC hour; the features use PM2.5 hours that ended by ``O`` and weather vintages with
``available_at <= O`` (as-of selection inside each location/model/valid-time row).
Horizon ``h`` targets the hour that starts at ``O + (h-1)`` hours and ends at
``O + h``; the label is that hour's untouched usable PM2.5 product, or null with an
explicit ``target_available = false`` (never imputed).

Join plan (``build_features``):

1. window features over the PM2.5 series, one row per station and origin (no join)
2. JOIN station-weather mapping, JOIN catalog dimension  broadcast    small dimensions
3. PM2.5 history JOIN weather history (last complete hour) sort-merge  large x large
4. explode horizons 1..24
5. JOIN weather history at the target hour               sort-merge   (forecast vintages)
6. JOIN reference targets at the target hour             sort-merge

``optimised=False`` builds the same result without the optimisation (no early filters,
no slimming of the weather vintages before the shuffle, dimensions not broadcast), so
the saved ``plans.txt`` shows both physical plans and a test checks they agree.

Output below ``--output``: ``features/date=*/`` Parquet (partitioned by origin date),
``manifest.json``, ``stats.json``, ``plans.txt``.
"""

import argparse
import json
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ml import common
from ml.common import HOUR, TEXT_TIME
from ml.quality_features import (
    AGE_LOOKBACK_HOURS,
    HISTORY_FEATURES,
    epoch,
    history_features,
)
from streaming.batch_input import BatchContext, check_name
from database.fusion import FUSED_PREFIX, SOURCE_PRIORITY
from streaming.quality.coverage import SUPPORTED_CADENCE_SECONDS
from streaming.quality.rules_v2 import WEATHER_UNITS

FEATURE_SCHEMA = "features-v1"
HORIZONS = tuple(range(1, 25))
WEATHER_VARIABLES = tuple(sorted(WEATHER_UNITS))
WIND_DIRECTION = "wind_direction_10m"
QUANTILES = (0.05, 0.25, 0.5, 0.75, 0.95, 0.99)


def weather_columns(prefix: str) -> list[str]:
    plain = [f"{prefix}_{v}" for v in WEATHER_VARIABLES if v != WIND_DIRECTION]
    return plain + [f"{prefix}_wind_dir_sin", f"{prefix}_wind_dir_cos", f"{prefix}_age_hours"]


WEATHER_NOW = weather_columns("wx_now")
WEATHER_TARGET = weather_columns("wx_tgt")
TIME_FEATURES = ["horizon", "origin_hour_sin", "origin_hour_cos", "origin_dow_sin",
                 "origin_dow_cos", "target_hour_sin", "target_hour_cos"]
STATION_FEATURES = ["catalog_hourly_sensors"]
# Numeric model inputs that can be null (the pipeline imputes them and flags the gap).
NULLABLE_FEATURES = HISTORY_FEATURES + WEATHER_NOW + WEATHER_TARGET + STATION_FEATURES
NUMERIC_FEATURES = TIME_FEATURES + NULLABLE_FEATURES
KEY_COLUMNS = ["station_id", "origin", "origin_epoch", "horizon", "target_hour_start", "valid_time"]
LABEL_COLUMNS = ["target", "target_available", "persistence"]


# --- Parameters -----------------------------------------------------------------


@dataclass(frozen=True)
class OriginSpec:
    """Hourly origins ``start, start+step, ...`` strictly before ``end`` (epoch seconds)."""

    start: int
    end: int
    step_hours: int = 1

    def __post_init__(self) -> None:
        common.whole_hour(self.start, "origin start")
        common.whole_hour(self.end, "origin end")
        if not self.start < self.end:
            raise ValueError("origin start must be before the end")
        if self.step_hours < 1:
            raise ValueError("origin step must be at least one hour")

    @property
    def last(self) -> int:
        step = self.step_hours * HOUR
        return self.start + (self.end - 1 - self.start) // step * step

    @classmethod
    def parse(cls, text: str) -> "OriginSpec":
        """``START/END`` or ``START/END/STEP_HOURS``; ISO times with a zone, END exclusive."""
        parts = text.split("/")
        if len(parts) not in (2, 3):
            raise ValueError("origins must be START/END[/STEP_HOURS]")
        return cls(common.epoch_of(parts[0]), common.epoch_of(parts[1]),
                   int(parts[2]) if len(parts) == 3 else 1)

    def describe(self) -> dict[str, Any]:
        return {"start": common.text_of(self.start), "end_exclusive": common.text_of(self.end),
                "step_hours": self.step_hours}


@dataclass(frozen=True)
class Dimensions:
    """The two small broadcast dimensions."""

    mapping: DataFrame  # station_id, location_id, model
    catalog: DataFrame  # station_id, catalog_hourly_sensors
    mapping_version: str | None
    catalog_version: str | None


def dimensions(spark: SparkSession, context: BatchContext, weather_model: str | None = None
               ) -> Dimensions:
    """Station -> weather location (one model per station, smallest name unless given)."""
    chosen: dict[str, Mapping[str, Any]] = {}
    for row in sorted(context.mappings, key=lambda m: (m["station_id"], m["model"])):
        if weather_model is None or row["model"] == weather_model:
            chosen.setdefault(row["station_id"], row)
    mapping = spark.createDataFrame(
        [(m["station_id"], m["location_id"], m["model"]) for m in chosen.values()],
        "station_id string, location_id string, model string")
    hourly: dict[str, int] = {}
    for sensor in context.catalog or ():
        hourly.setdefault(sensor["station_id"], 0)
        if sensor["expected_period_seconds"] == SUPPORTED_CADENCE_SECONDS:
            hourly[sensor["station_id"]] += 1
    catalog = spark.createDataFrame(
        [(station, float(count)) for station, count in sorted(hourly.items())],
        "station_id string, catalog_hourly_sensors double")
    return Dimensions(mapping, catalog, context.mapping_version, context.catalog_version)


# --- Reading products ---------------------------------------------------------------


def _date_bounds(frame: DataFrame, low: int, high: int) -> DataFrame:
    """Prune ``date=`` partitions: a day outside [low, high] cannot hold a needed row."""
    first = datetime.fromtimestamp(low, UTC).strftime("%Y-%m-%d")
    last = datetime.fromtimestamp(high, UTC).strftime("%Y-%m-%d")
    return frame.where((F.col("date") >= F.lit(first).cast("date"))
                       & (F.col("date") <= F.lit(last).cast("date")))


def read_products(spark: SparkSession, directory: str, origins: OriginSpec | None = None,
                  ) -> tuple[DataFrame, DataFrame]:
    """The PM2.5 and weather product tables of one batch generation directory.

    With ``origins`` the read is bounded to the days the features can need (history
    before the first origin, targets after the last), so Spark prunes ``date=``
    partitions.
    """
    pm25 = spark.read.parquet(f"{directory.rstrip('/')}/pm25_hourly")
    weather = spark.read.parquet(f"{directory.rstrip('/')}/weather")
    if origins is not None:
        low = origins.start - (AGE_LOOKBACK_HOURS + 2) * HOUR
        high = origins.last + (max(HORIZONS) + 1) * HOUR
        pm25, weather = _date_bounds(pm25, low, high), _date_bounds(weather, low, high)
    return pm25, weather


FUSED = "fused"


def station_links(context: BatchContext) -> list[tuple[str, str]]:
    """Station -> city grid point (weather location), one link per station."""
    links: dict[str, str] = {}
    for row in sorted(context.mappings, key=lambda m: (m["station_id"], m["model"])):
        links.setdefault(row["station_id"], row["location_id"])
    return sorted(links.items())


def fused_context(context: BatchContext) -> BatchContext:
    """The context plus a weather mapping for every ``fused:<location>`` station."""
    import copy

    extra = {}
    for row in context.mappings:
        key = row["location_id"].split(":", 1)[1] if ":" in row["location_id"] else row["location_id"]
        extra[(FUSED_PREFIX + key, row["model"])] = {
            "station_id": FUSED_PREFIX + key, "location_id": row["location_id"], "model": row["model"]}
    fused = copy.copy(context)
    fused.mappings = [*context.mappings, *extra.values()]
    return fused


def fuse_pm25(spark: SparkSession, pm25: DataFrame, context: BatchContext) -> DataFrame:
    """One series per city grid point: per hour the usable row of the best source.

    Cascade order is ``database.fusion.SOURCE_PRIORITY`` (openaq > waqi >
    open-meteo-aq); the Python reference is ``database.fusion.fuse_hours``.
    Stations without a weather mapping cannot be placed in a city and are dropped.
    """
    links = spark.createDataFrame(station_links(context), "station_id string, location_id string")
    rank = F.coalesce(*[F.when(F.col("station_id").startswith(source + ":"), F.lit(order))
                        for source, order in SOURCE_PRIORITY.items()],
                      F.lit(len(SOURCE_PRIORITY)))
    best = Window.partitionBy("location_id", "hour_start").orderBy(
        F.col("usable").desc(), F.col("_rank"), F.col("station_id"))
    columns = pm25.columns
    return (
        pm25.join(F.broadcast(links), "station_id")
        .withColumn("_rank", rank)
        .withColumn("_n", F.row_number().over(best))
        .where(F.col("_n") == 1)
        .withColumn("station_id", F.concat(
            F.lit(FUSED_PREFIX), F.regexp_replace("location_id", "^[^:]*:", "")))
        .select(*columns)
    )


def select_pm25_source(pm25: DataFrame, source: str | None) -> DataFrame:
    """Keep the stations of one PM2.5 source (station ids are ``<source>:<id>``).

    ``None`` keeps every source. ``fused`` is handled by ``fuse_pm25`` instead.
    """
    if not source or source == FUSED:
        return pm25
    if ":" in source or not source.strip():
        raise ValueError("pm25 source must be a bare source name such as open-meteo-aq")
    return pm25.where(F.col("station_id").startswith(source + ":"))


def apply_pm25_source(spark: SparkSession, pm25: DataFrame, context: BatchContext,
                      source: str | None) -> tuple[DataFrame, BatchContext]:
    """The PM2.5 series one model may see; training and prediction share this rule.

    ``None`` keeps every station. A named source or ``fused`` keeps only stations of the
    mapping file, so that file also decides which places are used.
    """
    if not source:
        return pm25, context
    if source == FUSED:
        return fuse_pm25(spark, pm25, context), fused_context(context)
    mapped = spark.createDataFrame(
        [(station,) for station, _ in station_links(context)], "station_id string")
    return select_pm25_source(pm25, source).join(
        F.broadcast(mapped), "station_id", "left_semi"), context


def generation_info(spark: SparkSession, directory: str) -> dict[str, Any] | None:
    """Identity of the batch generation (its ``manifest`` text), if it was written."""
    try:
        line = spark.read.text(f"{directory.rstrip('/')}/manifest").first()
    except Exception:  # noqa: BLE001 - absent for hand-made inputs
        return None
    document = json.loads(line["value"]) if line else {}
    keys = ("generation_id", "scope", "run_id", "rule_version", "input_sha256", "counts")
    return {k: document.get(k) for k in keys}


# --- Weather side ---------------------------------------------------------------------


def _slim_sql(column: str) -> str:
    """Vintages reduced to ``available_at`` and one usable value per variable."""
    fields = ", ".join(
        f"'{v}', element_at(filter(x.variables, y -> y.name = '{v}' AND y.usable), 1).value"
        for v in WEATHER_VARIABLES)
    return f"transform({column}, x -> named_struct('available_at', x.available_at, {fields}))"


def _weather_side(weather: DataFrame, valid_name: str, vintages: str, *, optimised: bool,
                  low: int, high: int) -> DataFrame:
    """Weather rows keyed by ``(location_id, model, <valid_name>)``.

    Optimised: filter to the needed valid times and slim the vintages *before* the
    shuffle. Otherwise the full vintage arrays travel through the join.
    """
    frame = weather.select("location_id", "model", epoch("valid_time").alias(valid_name),
                           F.col("vintages").alias(vintages))
    if not optimised:
        return frame
    return (frame.where((F.col(valid_name) >= low) & (F.col(valid_name) < high))
            .withColumn(vintages, F.expr(_slim_sql(vintages))))


def _as_of(frame: DataFrame, *, vintages: str, prefix: str, optimised: bool) -> DataFrame:
    """Per row the newest vintage with ``available_at <= cutoff`` (a later one is invisible).

    Vintages are stored newest first, so the first one that passes the filter is the
    newest available one. No vintage -> null variables and a null age.
    """
    if not optimised:
        frame = frame.withColumn(vintages, F.expr(_slim_sql(vintages)))
    chosen = F.expr(f"element_at(filter({vintages}, v -> v.available_at <= cutoff), 1)")
    frame = frame.withColumn("_vintage", chosen)
    columns: dict[str, Any] = {}
    for variable in WEATHER_VARIABLES:
        value = F.col("_vintage")[variable]
        if variable == WIND_DIRECTION:  # circular: 359 degrees is next to 0
            columns[f"{prefix}_wind_dir_sin"] = F.sin(F.radians(value))
            columns[f"{prefix}_wind_dir_cos"] = F.cos(F.radians(value))
        else:
            columns[f"{prefix}_{variable}"] = value
    columns[f"{prefix}_age_hours"] = (
        F.col("origin_epoch") - epoch(F.col("_vintage")["available_at"])) / F.lit(float(HOUR))
    return frame.select("*", *(e.alias(n) for n, e in columns.items())).drop("_vintage", vintages)


# --- The feature plan -----------------------------------------------------------------


def _cyclic(frame: DataFrame, name: str, value: Any, period: int) -> DataFrame:
    angle = value * F.lit(2 * 3.141592653589793 / period)
    return frame.withColumn(f"{name}_sin", F.sin(angle)).withColumn(f"{name}_cos", F.cos(angle))


def _hour_of_day(epoch_column: str) -> Any:
    return F.hour(F.timestamp_seconds(epoch_column)).cast("double")


def _stage(frame: DataFrame, dim: DataFrame, optimised: bool) -> DataFrame:
    """Join a small dimension: broadcast when optimised, otherwise left to the planner."""
    return frame.join(F.broadcast(dim) if optimised else dim, "station_id", "left")


def stations_grid(pm25: DataFrame, origins: OriginSpec) -> DataFrame:
    """One row per station and origin, from the stations present in ``pm25``."""
    return pm25.select("station_id").distinct().select(
        "station_id", F.explode(F.sequence(
            F.lit(origins.start).cast("long"), F.lit(origins.last).cast("long"),
            F.lit(origins.step_hours * HOUR).cast("long"))).alias("origin_epoch")
    ).withColumn("last_epoch", F.col("origin_epoch") - HOUR)


def build_features(
    pm25: DataFrame,
    weather: DataFrame,
    dims: Dimensions,
    origins: OriginSpec,
    *,
    targets: DataFrame | None = None,
    horizons: Sequence[int] = HORIZONS,
    optimised: bool = True,
) -> tuple[DataFrame, DataFrame]:
    """Return ``(hourly, examples)``.

    ``hourly`` has one row per station and origin (history, quality and last-hour
    weather features; used for the statistics). ``examples`` expands it over
    ``horizons`` and adds target-hour weather and the label. ``targets`` is the
    reference ``pm25_hourly`` table the labels come from (default ``pm25``); pass the
    normal-run table to score noisy-run features against untouched labels. For
    inference pass an empty frame (``pm25.where(F.lit(False))``): every ``target`` is
    then null and ``target_available`` false.
    """
    start, last = origins.start, origins.last
    low_history = start - (AGE_LOOKBACK_HOURS + 1) * HOUR
    reference = pm25 if targets is None else targets
    if optimised:
        pm25 = pm25.where((epoch("hour_start") >= low_history) & (epoch("hour_start") < last))
        reference = reference.where((epoch("hour_start") >= start)
                                    & (epoch("hour_start") <= last + max(horizons) * HOUR))
    grid = stations_grid(pm25, origins)
    # 1. history windows over the PM2.5 series with the origin grid as placeholders
    frame = history_features(pm25, grid.select("station_id", F.col("last_epoch").alias("hour_epoch"))
                             ).withColumnRenamed("hour_epoch", "last_epoch")
    frame = frame.withColumn("origin_epoch", F.col("last_epoch") + HOUR)
    # 2. small dimensions
    frame = _stage(_stage(frame, dims.mapping, optimised), dims.catalog, optimised)
    frame = frame.withColumn("cutoff", F.date_format(F.timestamp_seconds("origin_epoch"), TEXT_TIME))
    # 3. large x large: weather at the last complete hour (valid time = hour start)
    now = _weather_side(weather, "last_epoch", "now_vintages", optimised=optimised,
                        low=start - HOUR, high=last)
    frame = frame.hint("merge").join(
        now.hint("merge"), ["location_id", "model", "last_epoch"], "left")
    hourly = _as_of(frame, vintages="now_vintages", prefix="wx_now", optimised=optimised)
    hourly = hourly.withColumn("pm25_last", F.col("pm25_lag_1"))

    # 4. direct multi-horizon examples
    examples = hourly.withColumn(
        "horizon", F.explode(F.array(*[F.lit(int(h)) for h in horizons])))
    examples = examples.withColumn(
        "target_epoch", F.col("origin_epoch") + (F.col("horizon") - 1) * HOUR)
    # 5. large x large: weather valid at the target hour, only vintages fetched by the origin
    target_wx = _weather_side(weather, "target_epoch", "target_vintages", optimised=optimised,
                              low=start, high=last + max(horizons) * HOUR)
    examples = examples.hint("merge").join(
        target_wx.hint("merge"), ["location_id", "model", "target_epoch"], "left")
    examples = _as_of(examples, vintages="target_vintages", prefix="wx_tgt", optimised=optimised)
    # 6. large x large: the reference label
    labels = reference.select(
        "station_id", epoch("hour_start").alias("target_epoch"),
        F.col("value_ug_m3").alias("target"))
    examples = examples.hint("merge").join(labels.hint("merge"), ["station_id", "target_epoch"], "left")

    examples = examples.withColumn("origin", F.col("cutoff"))
    examples = examples.withColumn("target_available", F.col("target").isNotNull())
    examples = examples.withColumn("persistence", F.col("pm25_lag_1"))
    examples = examples.withColumn(
        "target_hour_start", F.date_format(F.timestamp_seconds("target_epoch"), TEXT_TIME))
    examples = examples.withColumn("valid_time", F.date_format(
        F.timestamp_seconds(F.col("target_epoch") + HOUR), TEXT_TIME))
    examples = _cyclic(examples, "origin_hour", _hour_of_day("origin_epoch"), 24)
    examples = _cyclic(examples, "origin_dow",
                       (F.dayofweek(F.timestamp_seconds("origin_epoch")) - 1).cast("double"), 7)
    examples = _cyclic(examples, "target_hour", _hour_of_day("target_epoch"), 24)
    examples = examples.withColumn("horizon", F.col("horizon").cast("double"))
    examples = examples.withColumn("date", F.date_format(F.timestamp_seconds("origin_epoch"), "yyyy-MM-dd"))
    examples = examples.select(
        *KEY_COLUMNS, *(c for c in NUMERIC_FEATURES if c not in KEY_COLUMNS), *LABEL_COLUMNS, "date")
    return hourly, examples


# --- Time-series statistics ------------------------------------------------------------


def time_series_statistics(pm25: DataFrame, hourly: DataFrame) -> dict[str, Any]:
    """Per-station correlations, percentiles and autocorrelations, plus pooled quantiles.

    ``corr_with_weather`` pairs each PM2.5 hour with the weather vintage available at
    the end of that hour. ``autocorrelation`` is the Pearson correlation between a
    station's hourly values and the values 1 and 24 hours earlier (hours with both).
    """
    valid = pm25.select("station_id", epoch("hour_start").alias("t"),
                        F.col("value_ug_m3").alias("value")).where(F.col("value").isNotNull())
    series = Window.partitionBy("station_id").orderBy("t")
    shifted = valid.select(
        "station_id", "value",
        F.first("value").over(series.rangeBetween(-HOUR, -HOUR)).alias("prev_1"),
        F.first("value").over(series.rangeBetween(-24 * HOUR, -24 * HOUR)).alias("prev_24"))
    per_station = shifted.groupBy("station_id").agg(
        F.count("value").alias("n"),
        F.avg("value").alias("mean"), F.stddev_samp("value").alias("std"),
        F.min("value").alias("min"), F.max("value").alias("max"),
        F.percentile_approx("value", list(QUANTILES), 1000).alias("quantiles"),
        F.corr("value", "prev_1").alias("acf_1"), F.corr("value", "prev_24").alias("acf_24"),
        F.count(F.when(F.col("prev_1").isNotNull(), 1)).alias("pairs_1"),
        F.count(F.when(F.col("prev_24").isNotNull(), 1)).alias("pairs_24"))
    weather_corr = hourly.where(F.col("pm25_lag_1").isNotNull()).groupBy("station_id").agg(*[
        agg for v in WEATHER_VARIABLES if v != WIND_DIRECTION
        for agg in (F.corr("pm25_lag_1", f"wx_now_{v}").alias(f"corr_{v}"),
                    F.count(F.when(F.col(f"wx_now_{v}").isNotNull(), 1)).alias(f"n_{v}"))
    ] + [
        F.corr("pm25_lag_1", "wx_now_wind_dir_sin").alias("corr_wind_dir_sin"),
        F.count(F.when(F.col("wx_now_wind_dir_sin").isNotNull(), 1)).alias("n_wind_dir_sin"),
        F.corr("pm25_lag_1", "wx_now_wind_dir_cos").alias("corr_wind_dir_cos"),
        F.count(F.when(F.col("wx_now_wind_dir_cos").isNotNull(), 1)).alias("n_wind_dir_cos"),
    ])
    wx = {r["station_id"]: r.asDict() for r in weather_corr.collect()}

    def number(value: Any) -> float | None:
        return None if value is None or value != value else float(value)  # NaN -> null

    stations: dict[str, Any] = {}
    for row in per_station.collect():
        weather_row = wx.get(row["station_id"], {})
        stations[row["station_id"]] = {
            "hours_with_value": row["n"],
            "mean": number(row["mean"]), "std": number(row["std"]),
            "min": number(row["min"]), "max": number(row["max"]),
            "quantiles": {str(q): number(v) for q, v in zip(QUANTILES, row["quantiles"])},
            "autocorrelation": {
                "lag_1h": {"r": number(row["acf_1"]), "pairs": row["pairs_1"]},
                "lag_24h": {"r": number(row["acf_24"]), "pairs": row["pairs_24"]},
            },
            "corr_with_weather": {
                name: {"r": number(weather_row.get(f"corr_{name}")),
                       "pairs": weather_row.get(f"n_{name}", 0)}
                for name in ("wind_dir_sin", "wind_dir_cos") if f"corr_{name}" in weather_row
            } | {
                v: {"r": number(weather_row.get(f"corr_{v}")), "pairs": weather_row.get(f"n_{v}", 0)}
                for v in WEATHER_VARIABLES if v != WIND_DIRECTION and f"corr_{v}" in weather_row
            },
        }
    pooled = valid.stat.approxQuantile("value", list(QUANTILES), 0.001)
    return {
        "schema": "stats-v1",
        "pm25_quantiles_pooled": {str(q): v for q, v in zip(QUANTILES, pooled)},
        "stations": stations,
    }


# --- Manifest, plans, CLI ---------------------------------------------------------------


def plans_text(frames: Mapping[str, DataFrame]) -> str:
    """``explain("formatted")`` of each frame (evidence for the join optimisation)."""
    explain = None
    parts = []
    for name, frame in frames.items():
        explain = explain or frame.sparkSession._jvm.PythonSQLUtils.explainString
        parts.append(f"=== {name} ===\n" + explain(frame._jdf.queryExecution(), "formatted"))
    return "\n".join(parts)


def content_checksum(frame: DataFrame, columns: Iterable[str]) -> int:
    """Order-independent hash of the rows: wrapping sum of per-row 64-bit hashes."""
    return int(frame.agg(F.sum(F.xxhash64(*[F.col(c) for c in columns]))).first()[0] or 0)


def configure(spark: SparkSession) -> None:
    """Plan-defining settings: only hinted joins broadcast and the executed plan is final."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.enabled", "false")


def write_features(
    spark: SparkSession, *, products: str, context: BatchContext, output: str,
    origins: OriginSpec, targets_products: str | None = None, weather_model: str | None = None,
    overwrite: bool = False, extra_manifest: Mapping[str, Any] | None = None,
    pm25_source: str | None = None,
) -> dict[str, Any]:
    """Build, save and describe one feature version; returns the manifest."""
    from pyspark.storagelevel import StorageLevel

    targets_products = targets_products or None
    weather_model = weather_model or None
    configure(spark)
    version = check_name(output.rstrip("/").rsplit("/", 1)[-1], "feature_version")
    manifest_path = f"{output.rstrip('/')}/manifest.json"
    if not overwrite and common.exists(spark, manifest_path):
        raise FileExistsError(f"{manifest_path} exists: a feature version is immutable; "
                              "use a new --output or --overwrite")
    pm25, weather = read_products(spark, products, origins)
    targets = read_products(spark, targets_products, origins)[0] if targets_products else None
    if targets is not None:
        targets, _ = apply_pm25_source(spark, targets, context, pm25_source)
    pm25, context = apply_pm25_source(spark, pm25, context, pm25_source)
    dims = dimensions(spark, context, weather_model)
    optimised = build_features(pm25, weather, dims, origins, targets=targets)
    naive = build_features(pm25, weather, dims, origins, targets=targets, optimised=False)
    common.write_text(spark, f"{output.rstrip('/')}/plans.txt", plans_text({
        "features_before: no early filter, no slimming, dimensions not broadcast": naive[1],
        "features_after: filter early, slim weather, broadcast dimensions": optimised[1]}))
    hourly, examples = optimised
    hourly = hourly.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        stats = time_series_statistics(pm25, hourly)
        stats.update(feature_version=version, origins=origins.describe())
        common.write_json(spark, f"{output.rstrip('/')}/stats.json", stats)
        (examples.repartition("date").write.mode("overwrite").partitionBy("date")
         .parquet(f"{output.rstrip('/')}/features"))
    finally:
        hourly.unpersist()
    written = spark.read.parquet(f"{output.rstrip('/')}/features")
    counts = written.agg(
        F.count("*").alias("examples"),
        F.countDistinct("station_id").alias("stations"),
        F.countDistinct("origin_epoch").alias("origins"),
        F.sum(F.col("target_available").cast("long")).alias("with_target"),
        F.sum(F.col("persistence").isNotNull().cast("long")).alias("with_persistence"),
    ).first().asDict()
    manifest = {
        "schema": FEATURE_SCHEMA,
        "feature_version": version,
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "origins": origins.describe(),
        "horizons": [min(HORIZONS), max(HORIZONS)],
        "inputs": {
            "products": products,
            "generation": generation_info(spark, products),
            "targets_products": targets_products,
            "targets_generation": (generation_info(spark, targets_products)
                                   if targets_products else None),
            "mapping_version": dims.mapping_version,
            "catalog_version": dims.catalog_version,
            "weather_model": weather_model,
            "pm25_source": pm25_source or None,
        },
        "columns": {"keys": KEY_COLUMNS, "numeric": NUMERIC_FEATURES, "labels": LABEL_COLUMNS},
        "counts": {k: int(v or 0) for k, v in counts.items()},
        "content_checksum_xxhash64": content_checksum(
            written, ["station_id", "origin_epoch", "horizon", *NUMERIC_FEATURES, "target"]),
        "code": common.code_version(),
        "spark_version": spark.version,
        **(extra_manifest or {}),
    }
    common.write_json(spark, manifest_path, manifest)
    return manifest


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Build one immutable forecast feature version.")
    result.add_argument("--products", required=True,
                        help="batch generation directory holding pm25_hourly/ and weather/")
    result.add_argument("--targets-products",
                        help="generation directory the labels come from (default: --products); "
                             "use the normal run when --products is a noisy run")
    result.add_argument("--mapping-file", required=True, help="frozen station-weather mapping")
    result.add_argument("--catalog-file", help="frozen coverage catalog (optional)")
    result.add_argument("--weather-model", help="use only this weather model for every station")
    result.add_argument("--pm25-source",
                        help="'fused' = one series per city (openaq > waqi > open-meteo-aq); "
                             "or one source such as openaq, mapped stations only; "
                             "default: every station as is")
    result.add_argument("--output", required=True, help="<features root>/<feature_version>")
    result.add_argument("--origins", required=True, help="START/END[/STEP_HOURS], END exclusive")
    result.add_argument("--overwrite", action="store_true")
    result.add_argument("--master", help="default: SPARK_MASTER, else spark-defaults")
    return result


def main(argv: list[str] | None = None) -> int:
    import os

    args = parser().parse_args(argv)
    spark = common.spark_session("ml-features", args.master or os.getenv("SPARK_MASTER"))
    spark.sparkContext.setLogLevel("WARN")
    try:
        context = common.load_context(
            spark, catalog_file=args.catalog_file or None, mapping_file=args.mapping_file)
        manifest = write_features(
            spark, products=args.products, context=context, output=args.output,
            origins=OriginSpec.parse(args.origins),
            targets_products=args.targets_products or None,
            weather_model=args.weather_model or None, overwrite=args.overwrite,
            pm25_source=args.pm25_source or None)
    finally:
        spark.stop()
    print(json.dumps({k: manifest[k] for k in ("feature_version", "counts")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
