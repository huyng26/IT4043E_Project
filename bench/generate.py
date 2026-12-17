"""Deterministic synthetic workloads for the performance benchmarks.

``python -m bench.generate --root ROOT --workload NAME --records 100000`` writes, below
``ROOT/bench/NAME/``:

``archive/``         interface-B shaped rows (raw byte envelopes) partitioned by ``date``
``hourly/``          PM2.5 station-hour products (product schema v1 columns) by ``date``
``weather_hourly/``  weather station-hour rows by ``date``
``stations/``        station dimension with coordinates (one file)
``workload.json``    parameters, exact known counts, content fingerprint, ``workload_hash``

Every row carries ``dataset=benchmark`` and ``run_id=<workload>``. Nothing here is real
air quality data, and benchmark data must never be mixed into live facts, experiment
runs or model targets.

Generation is distributed (``spark.range`` plus column expressions, no driver loops).
All randomness is ``xxhash64`` of (seed, identity), so the same parameters give the same
rows on any cluster size. Row ``i`` owns "slot" ``i``; an odd row is, with the configured
probabilities, a *duplicate* (same bytes, new Kafka offset) or a *correction* (same event
ID, later ``collected_at``, changed value) of the previous slot, and the slot it would
have used stays empty. Slots map to (station, sensor/weather, hour) in a fixed order, so
the hourly tables are computed from the same functions and agree with the archive.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from datetime import UTC, date, datetime, timedelta

from bench import DATASET
from bench import common as C

SCHEMA_VERSION = 1
KINDS = 3  # per station-hour: PM2.5 sensor a, sensor b, weather
TOPIC_PM25, TOPIC_WEATHER = "air_quality_raw", "weather_raw"
KAFKA_PARTITIONS = 3
EPOCH = "bench-epoch-1"
MODEL = "gfs_seamless"
CORRECTION_DELTA = 4.0
CORRECTION_DELAY_MINUTES = 30

# (country, locality, latitude, longitude): clusters, so the station graph has structure.
CLUSTERS = [
    ("VN", "Hanoi", 21.03, 105.85), ("VN", "Ho Chi Minh City", 10.78, 106.70),
    ("TH", "Bangkok", 13.75, 100.50), ("ID", "Jakarta", -6.21, 106.85),
    ("IN", "Delhi", 28.61, 77.21), ("IN", "Mumbai", 19.08, 72.88),
    ("CN", "Beijing", 39.90, 116.40), ("MN", "Ulaanbaatar", 47.92, 106.92),
    ("PL", "Krakow", 50.06, 19.94), ("DE", "Berlin", 52.52, 13.40),
    ("US", "Los Angeles", 34.05, -118.24), ("CL", "Santiago", -33.45, -70.67),
]
CLUSTER_SPREAD_DEGREES = 0.3  # stations lie within about +-17 km of a cluster centre

PM25_SCHEMA = (
    "event_id string, sensor_id string, station_id string, period_start string, "
    "period_end string, value double, collected_at string, revision_hash string"
)
ARCHIVE_COLUMNS = (
    "dataset", "run_id", "topic", "topic_epoch", "partition", "offset", "key", "value",
    "headers", "kafka_timestamp", "captured_at", "value_sha256", "date",
)


class WorkloadError(Exception):
    pass


# --- Parameters ----------------------------------------------------------------


def plan_workload(*, records, stations, days=None, seed=42, duplicate_rate=0.02,
                  correction_rate=0.01, start_date="2026-01-01"):
    """Validate parameters and derive the time layout. Pure Python, no Spark."""
    if records < 1 or stations < 1:
        raise WorkloadError("records and stations must be positive")
    if not (0 <= duplicate_rate and 0 <= correction_rate and 2 * (duplicate_rate + correction_rate) <= 1):
        raise WorkloadError("2 * (duplicate_rate + correction_rate) must be within [0, 1]")
    first = date.fromisoformat(start_date)
    hours_needed = math.ceil(records / (stations * KINDS))
    days = days or math.ceil(hours_needed / 24)
    hours_total = days * 24
    if hours_needed > hours_total:
        raise WorkloadError(
            f"{records} records over {stations} stations need {math.ceil(hours_needed / 24)} "
            f"days; --days {days} is too few"
        )
    return {
        "records": records, "stations": stations, "days": days, "seed": seed,
        "duplicate_rate": duplicate_rate, "correction_rate": correction_rate,
        "start_date": first.isoformat(), "hours_needed": hours_needed,
        "hour_stride": hours_total // hours_needed,
        "end_date": (first + timedelta(days=days - 1)).isoformat(),
    }


# --- Column functions (all pure expressions) -------------------------------------


def _fn():
    from pyspark.sql import functions as F

    return F


def uniform(seed, *cols):
    F = _fn()
    return F.pmod(F.xxhash64(F.lit(int(seed)), *cols), F.lit(1_000_000)) / 1_000_000.0


def slot_kind(slot, p):
    """'base', 'dup' or 'corr' for the row that owns ``slot``."""
    F = _fn()
    u = uniform(p["seed"], slot)
    odd = (slot % 2) == 1
    dup_cut, corr_cut = 2 * p["duplicate_rate"], 2 * (p["duplicate_rate"] + p["correction_rate"])
    return (
        F.when(odd & (u < dup_cut), "dup")
        .when(odd & (u < corr_cut), "corr")
        .otherwise("base")
    )


def slot_coordinates(slot, p):
    """station index, kind (0/1 PM2.5 sensor, 2 weather), hour index and offset."""
    F = _fn()
    station = (slot % p["stations"]).cast("int")
    q = F.floor(slot / p["stations"])
    hour_index = F.floor(q / KINDS)
    return {
        "station": station,
        "kind": (q % KINDS).cast("int"),
        "hour_index": hour_index,
        "hour_offset": (hour_index * p["hour_stride"]).cast("long"),
    }


def pm25_value(p, station, hour_index, sensor):
    F = _fn()
    base = 8.0 + (station % 17) * 2.5
    diurnal = 6.0 * F.sin(2 * math.pi * (hour_index % 24) / 24.0)
    noise = uniform(p["seed"] + 1, station, hour_index, sensor) * 20.0 - 10.0
    return F.round(F.greatest(base + diurnal + noise, F.lit(0.5)), 2)


def weather_values(p, station, hour_index):
    F = _fn()
    u = lambda salt: uniform(p["seed"] + salt, station, hour_index)  # noqa: E731
    return {
        "temperature_2m": F.round(15.0 + 10.0 * F.sin(2 * math.pi * (hour_index % 24) / 24.0) + u(11) * 4, 1),
        "relative_humidity_2m": F.round(40 + u(12) * 55, 0),
        "surface_pressure": F.round(1000 + u(13) * 25, 1),
        "wind_speed_10m": F.round(u(14) * 9, 2),
        "wind_direction_10m": F.round(u(15) * 359, 0),
        "precipitation": F.when(u(16) < 0.15, F.round(u(17) * 3, 2)),
    }


def _stamp(column):
    F = _fn()
    return F.date_format(column, "yyyy-MM-dd'T'HH:mm:ss'Z'")


def hour_columns(p, hour_offset):
    """period start/end text, the date partition and timestamps for an hour offset."""
    F = _fn()
    epoch = int(datetime.fromisoformat(p["start_date"]).replace(tzinfo=UTC).timestamp())
    start_ts = F.timestamp_seconds(F.lit(epoch) + hour_offset * 3600)
    return {
        "start": start_ts,
        "period_start": _stamp(start_ts),
        "period_end": _stamp(F.timestamp_seconds(F.lit(epoch) + hour_offset * 3600 + 3600)),
        "date": F.date_format(start_ts, "yyyy-MM-dd"),
    }


# --- Tables ---------------------------------------------------------------------


def stations_table(spark, p, workload):
    F = _fn()
    clusters = spark.createDataFrame(
        [(i, *c) for i, c in enumerate(CLUSTERS)], "cluster int, country_code string, locality string, clat double, clon double"
    )
    s = spark.range(p["stations"]).withColumn("idx", F.col("id").cast("int"))
    s = s.withColumn("cluster", F.col("idx") % len(CLUSTERS)).join(F.broadcast(clusters), "cluster")
    jitter = lambda salt: (uniform(p["seed"] + salt, F.col("idx")) - 0.5) * 2 * CLUSTER_SPREAD_DEGREES  # noqa: E731
    return s.select(
        F.concat(F.lit("openaq:"), (F.col("idx") + 1).cast("string")).alias("station_id"),
        F.concat(F.lit("Synthetic station "), (F.col("idx") + 1).cast("string")).alias("name"),
        "country_code", "locality",
        F.round(F.col("clat") + jitter(21), 5).alias("latitude"),
        F.round(F.col("clon") + jitter(22), 5).alias("longitude"),
        F.lit(False).alias("is_mobile"),
        F.lit(DATASET).alias("dataset"), F.lit(workload).alias("run_id"),
    )


def _station_id(station):
    F = _fn()
    return F.concat(F.lit("openaq:"), (station + 1).cast("string"))


def archive_table(spark, p, workload, partitions):
    """Raw-byte envelopes in the interface-B columns, plus the ``date`` partition."""
    F = _fn()
    i = F.col("id")
    kind = slot_kind(i, p)
    slot = F.when(kind != "base", i - 1).otherwise(i)
    c = slot_coordinates(slot, p)
    h = hour_columns(p, c["hour_offset"])
    station_id = _station_id(c["station"])
    sensor = c["kind"]
    corr = kind == "corr"
    value = pm25_value(p, c["station"], c["hour_index"], sensor)
    value = F.when(corr, F.round(value + CORRECTION_DELTA, 2)).otherwise(value)
    delay = F.when(corr, F.lit(CORRECTION_DELAY_MINUTES)).otherwise(F.lit(5))
    collected = F.timestamp_seconds(F.unix_timestamp(h["start"]) + 3600 + delay * 60)
    collected_text = _stamp(collected)
    sensor_id = (1_000_000 + c["station"] * 2 + sensor).cast("string")
    event_id = F.sha2(F.concat_ws("|", F.lit("openaq"), station_id, sensor_id, h["period_start"]), 256)
    revision = F.sha2(F.concat_ws("|", event_id, value.cast("string"), collected_text), 256)
    options = {"ignoreNullFields": "false"}
    pm25 = F.to_json(F.struct(
        collected_text.alias("collected_at"), event_id.alias("event_id"), collected_text.alias("ingested_at"),
        h["period_end"].alias("period_end"), h["period_start"].alias("period_start"),
        F.lit("pm25").alias("pollutant"),
        F.struct(
            F.struct(F.lit(False).alias("hasFlags")).alias("flagInfo"),
            F.struct(F.lit(2).alias("id"), F.lit("pm25").alias("name"), F.lit("µg/m³").alias("units")).alias("parameter"),
            F.struct(
                F.struct(h["period_start"].alias("utc")).alias("datetimeFrom"),
                F.struct(h["period_end"].alias("utc")).alias("datetimeTo"),
            ).alias("period"),
            value.alias("value"),
        ).alias("provider_payload"),
        F.concat(F.lit("bench-"), slot.cast("string")).alias("raw_response_id"),
        revision.alias("revision_hash"), F.lit(1).alias("schema_version"),
        sensor_id.alias("sensor_id"), F.lit("openaq").alias("source"),
        F.array().cast("array<string>").alias("source_flags"),
        station_id.alias("station_id"), F.lit("µg/m³").alias("unit"), value.alias("value"),
    ), options)
    wx = weather_values(p, c["station"], c["hour_index"])
    location = F.concat(F.lit("grid:"), (c["station"] + 1).cast("string"))
    units = F.struct(*[F.lit(u).alias(n) for n, u in (
        ("precipitation", "mm"), ("relative_humidity_2m", "%"), ("surface_pressure", "hPa"),
        ("temperature_2m", "°C"), ("wind_direction_10m", "°"), ("wind_speed_10m", "m/s"))])
    values = F.struct(*[wx[n].alias(n) for n in sorted(wx)])
    w_event = F.sha2(F.concat_ws("|", F.lit("open-meteo"), location, F.lit(MODEL), h["period_start"]), 256)
    w_available = collected_text
    w_vintage = F.sha2(F.concat_ws("|", w_event, w_available, F.to_json(values)), 256)
    weather = F.to_json(F.struct(
        F.lit("recorded_fetch_time").alias("availability_basis"), w_available.alias("available_at"),
        w_available.alias("collected_at"), F.lit("modeled_weather").alias("data_kind"),
        w_event.alias("event_id"), w_available.alias("ingested_at"),
        F.lit(None).cast("string").alias("issue_time"), location.alias("location_id"),
        F.lit(MODEL).alias("model"), F.concat(F.lit("bench-"), slot.cast("string")).alias("raw_response_id"),
        w_vintage.alias("revision_hash"), F.lit(1).alias("schema_version"),
        F.lit("open-meteo").alias("source"), F.array(station_id).alias("station_ids"),
        units.alias("units"), h["period_start"].alias("valid_time"), values.alias("values"),
        w_vintage.alias("vintage_id"),
    ), options)
    is_weather = c["kind"] == 2
    payload = F.when(is_weather, weather).otherwise(pm25).cast("binary")
    captured = F.timestamp_seconds(F.unix_timestamp(collected) + F.when(kind == "dup", F.lit(1)).otherwise(F.lit(0)))
    frame = spark.range(0, p["records"], 1, partitions).select(
        F.lit(DATASET).alias("dataset"), F.lit(workload).alias("run_id"),
        F.when(is_weather, F.lit(TOPIC_WEATHER)).otherwise(F.lit(TOPIC_PM25)).alias("topic"),
        F.lit(EPOCH).alias("topic_epoch"),
        (i % KAFKA_PARTITIONS).cast("int").alias("partition"),
        F.floor(i / KAFKA_PARTITIONS).cast("long").alias("offset"),
        F.when(is_weather, location).otherwise(station_id).cast("binary").alias("key"),
        payload.alias("value"),
        F.array().cast("array<struct<key:string,value:binary>>").alias("headers"),
        captured.alias("kafka_timestamp"), captured.alias("captured_at"),
        F.sha2(payload, 256).alias("value_sha256"),
        h["date"].alias("date"),
    )
    return frame


def hourly_tables(spark, p, workload):
    """PM2.5 and weather station-hour tables from the same slot functions as the archive."""
    F = _fn()
    S, H = p["stations"], p["hours_needed"]
    g = spark.range(0, S * H)
    station, hour_index = (g.id % S).cast("int"), F.floor(g.id / S)
    offset = (hour_index * p["hour_stride"]).cast("long")
    h = hour_columns(p, offset)

    def slot_of(kind):
        return (hour_index * KINDS + kind) * S + station

    def exists(kind):
        slot = slot_of(kind)
        return (slot < p["records"]) & (slot_kind(slot, p) == "base")

    def current_value(k):
        """Newest revision: a correction in the next row replaces the base value."""
        slot = slot_of(k)
        base = pm25_value(p, station, hour_index, F.lit(k))
        corrected = (slot % 2 == 0) & (slot + 1 < p["records"]) & (slot_kind(slot + 1, p) == "corr")
        return F.when(exists(k), F.when(corrected, F.round(base + CORRECTION_DELTA, 2)).otherwise(base))

    sensor_values = [current_value(k) for k in (0, 1)]
    usable_count = sum(F.when(v.isNotNull(), 1).otherwise(0) for v in sensor_values)
    mean = (F.coalesce(sensor_values[0], F.lit(0.0)) + F.coalesce(sensor_values[1], F.lit(0.0))) / F.greatest(usable_count, F.lit(1))
    station_id = _station_id(station)
    hourly = g.select(
        F.concat_ws("|", F.lit("pm25"), station_id, h["period_start"]).alias("key"),
        station_id.alias("station_id"), h["period_start"].alias("hour_start"),
        F.when(usable_count > 0, F.round(mean, 4)).alias("value_ug_m3"),
        (usable_count > 0).alias("usable"),
        F.when(usable_count == 0, F.lit("no_observation")).alias("reason"),
        (usable_count / 2.0).alias("coverage"), F.lit(None).cast("string").alias("coverage_reason"),
        usable_count.alias("observation_count"), usable_count.alias("usable_count"),
        F.array().cast("array<string>").alias("quality_flags"), F.array().cast("array<string>").alias("warnings"),
        F.lit(DATASET).alias("dataset"), F.lit(workload).alias("run_id"), h["date"].alias("date"),
    ).where(slot_of(0) < p["records"])
    values = weather_values(p, station, hour_index)
    weather = g.select(
        station_id.alias("station_id"),
        F.concat(F.lit("grid:"), (station + 1).cast("string")).alias("location_id"),
        h["period_start"].alias("hour_start"),
        *[values[n].alias(n) for n in sorted(values)],
        F.lit(DATASET).alias("dataset"), F.lit(workload).alias("run_id"), h["date"].alias("date"),
    ).where(exists(2))
    return hourly, weather


def known_counts(spark, p):
    """Exact slot classification of the generated rows, from the same expression."""
    F = _fn()
    i = F.col("id")
    kind = slot_kind(i, p)
    slot = F.when(kind != "base", i - 1).otherwise(i)
    c = slot_coordinates(slot, p)
    rows = (
        spark.range(0, p["records"])
        .select(kind.alias("row_kind"), (c["kind"] == 2).alias("weather"))
        .groupBy("row_kind", "weather").count().collect()
    )
    table = {(r["row_kind"], r["weather"]): r["count"] for r in rows}
    total = lambda **sel: sum(  # noqa: E731
        n for (k, w), n in table.items()
        if sel.get("kind") in (None, k) and sel.get("weather") in (None, w)
    )
    return {
        "records": p["records"],
        "pm25_records": total(weather=False), "weather_records": total(weather=True),
        "duplicate_records": total(kind="dup"), "correction_records": total(kind="corr"),
        "distinct_events": p["records"] - total(kind="dup") - total(kind="corr"),
        "observed_duplicate_rate": total(kind="dup") / p["records"],
        "observed_correction_rate": total(kind="corr") / p["records"],
    }


# --- Orchestration -----------------------------------------------------------------


def validate_name(name):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name or "") or ".." in name:
        raise WorkloadError("workload name must be letters, digits, '.', '_' or '-'")


def workload_directory(root, name):
    validate_name(name)
    return C.join(root, "bench", name)


def generate(spark, *, root, workload, records, stations=200, days=None, seed=42,
             duplicate_rate=0.02, correction_rate=0.01, start_date="2026-01-01",
             partitions=None, overwrite=False, files_per_date=3):
    base = workload_directory(root, workload)
    manifest_path = C.join(base, "workload.json")
    if C.path_exists(spark, manifest_path) and not overwrite:
        raise WorkloadError(f"{manifest_path} exists; pass --overwrite to regenerate this workload")
    p = plan_workload(records=records, stations=stations, days=days, seed=seed,
                      duplicate_rate=duplicate_rate, correction_rate=correction_rate,
                      start_date=start_date)
    partitions = partitions or max(2, min(64, records // 200_000 + 2))
    F = _fn()
    started = datetime.now(UTC)
    if overwrite:
        for table in ("archive", "hourly", "weather_hourly", "stations"):
            C.remove_tree(spark, C.join(base, table), inside=base)

    def write(frame, name, *, by_date=True, sort=()):
        target = C.join(base, name)
        if by_date:
            spread = F.col("partition") if name == "archive" else F.pmod(
                F.xxhash64("station_id"), F.lit(files_per_date))
            frame = frame.repartition(p["days"] * files_per_date, F.col("date"), spread)
            if sort:
                frame = frame.sortWithinPartitions(*sort)
            frame.write.mode("overwrite").partitionBy("date").parquet(target)
        else:
            frame.coalesce(1).write.mode("overwrite").parquet(target)

    # Adaptive execution would coalesce the explicit file layout away.
    with C.conf_scope(spark, **{"spark.sql.adaptive.enabled": False}):
        write(archive_table(spark, p, workload, partitions), "archive", sort=("partition", "offset"))
        hourly, weather = hourly_tables(spark, p, workload)
        write(hourly, "hourly", sort=("station_id", "hour_start"))
        write(weather, "weather_hourly", sort=("station_id", "hour_start"))
        write(stations_table(spark, p, workload), "stations", by_date=False)

    counts = known_counts(spark, p)
    fingerprint = (
        spark.read.parquet(C.join(base, "archive"))
        .agg(
            F.count("*").alias("rows"),
            F.sum(F.xxhash64("topic", "partition", "offset", "value_sha256")).alias("checksum"),
            F.countDistinct("date").alias("dates"), F.min("date").alias("first_date"),
            F.max("date").alias("last_date"),
        ).first().asDict()
    )
    if fingerprint["rows"] != records:
        raise WorkloadError(f"archive has {fingerprint['rows']} rows, expected {records}")
    tables = {
        name: {
            "rows": spark.read.parquet(C.join(base, name)).count(),
            "bytes": C.path_bytes(spark, C.join(base, name)),
            "files": len(spark.read.parquet(C.join(base, name)).inputFiles()),
        }
        for name in ("archive", "hourly", "weather_hourly", "stations")
    }
    identity = {"parameters": p, "counts": counts, "fingerprint": fingerprint}
    manifest = {
        "schema_version": SCHEMA_VERSION, "dataset": DATASET, "name": workload,
        "run_id": workload, "records": records, "seed": seed, "parameters": p,
        "counts": counts, "fingerprint": fingerprint, "tables": tables,
        "workload_hash": hashlib.sha256(json.dumps(identity, sort_keys=True, default=str).encode()).hexdigest(),
        "note": (
            "Synthetic, labeled benchmark data. Not real air quality data; never mix it into "
            "live facts, experiment runs, features or model targets."
        ),
        "generated_at": started.isoformat(), "generated_with": C.commit_info(),
    }
    C.write_json(spark, manifest_path, manifest)
    return manifest


def load_manifest(spark, root, workload):
    return json.loads(C.read_text(spark, C.join(workload_directory(root, workload), "workload.json")))


def parser():
    a = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    a.add_argument("--root", required=True, help="archive root (hdfs://... or a local path)")
    a.add_argument("--workload", required=True, help="name, e.g. 100k or 1m")
    a.add_argument("--records", type=int, required=True)
    a.add_argument("--stations", type=int, default=200)
    a.add_argument("--days", type=int, help="date partitions; default fits the records")
    a.add_argument("--seed", type=int, default=42)
    a.add_argument("--duplicate-rate", type=float, default=0.02)
    a.add_argument("--correction-rate", type=float, default=0.01)
    a.add_argument("--start-date", default="2026-01-01")
    a.add_argument("--partitions", type=int, help="generation tasks")
    a.add_argument("--files-per-date", type=int, default=3)
    a.add_argument("--overwrite", action="store_true")
    a.add_argument("--master", help="e.g. local[2]; on the cluster spark-defaults decides")
    return a


def main(argv=None, *, spark=None):
    """``spark`` lets a test pass its own session; it is then left running."""
    args = parser().parse_args(argv)
    owned = spark is None
    spark = spark or C.build_session(f"bench-generate-{args.workload}", master=args.master)
    try:
        manifest = generate(
            spark, root=args.root, workload=args.workload, records=args.records,
            stations=args.stations, days=args.days, seed=args.seed,
            duplicate_rate=args.duplicate_rate, correction_rate=args.correction_rate,
            start_date=args.start_date, partitions=args.partitions, overwrite=args.overwrite,
            files_per_date=args.files_per_date,
        )
        print(json.dumps({k: manifest[k] for k in ("name", "records", "workload_hash", "counts", "tables")}, indent=2))
        return 0
    except WorkloadError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    finally:
        if owned:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
