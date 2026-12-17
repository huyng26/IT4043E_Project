"""SYNTHETIC hourly history for the P7 tests. Never real data; never a result.

``synthetic_history`` makes a few stations of hourly PM2.5 (a daily cycle, an AR(1)
disturbance and a weak weather dependence) and one weather location per station with an
observed vintage per hour (available 30 minutes after the valid time). Everything comes
from ``random.Random(seed)``, so the numbers are identical on every run. A few hours are
missing or unusable on purpose. ``write_products`` stores the rows in the Parquet layout
that ``streaming.quality_batch`` writes (``<dir>/pm25_hourly``, ``<dir>/weather``,
partitioned by ``date``) so the feature pipeline reads them like a real generation.
"""

import math
import random
from datetime import UTC, datetime, timedelta
from typing import Any

from ml.common import text_of

SYNTHETIC = True
START = datetime(2026, 3, 1, tzinfo=UTC)
MODEL = "synthetic-model"

PM25_SCHEMA = (
    "key string, station_id string, hour_start string, value_ug_m3 double, usable boolean, "
    "reason string, coverage double, coverage_reason string, observation_count long, "
    "usable_count long, quality_flags array<string>, warnings array<string>, date string"
)
WEATHER_SCHEMA = (
    "key string, location_id string, model string, valid_time string, "
    "vintages array<struct<vintage_order:string, vintage_id:string, available_at:string, "
    "collected_at:string, issue_time:string, variables:array<struct<name:string, value:double, "
    "unit:string, usable:boolean, flags:array<string>>>>>, date string"
)


def epoch(moment: datetime) -> int:
    return int(moment.timestamp())


def station_ids(count: int) -> list[str]:
    return [f"synthetic:{i}" for i in range(1, count + 1)]


def mapping_document(stations: list[str]) -> dict[str, Any]:
    return {"schema_version": 1, "mappings": [
        {"station_id": s, "location_id": f"loc:{s}", "model": MODEL} for s in stations]}


def catalog_document(stations: list[str]) -> dict[str, Any]:
    return {"schema_version": 1, "sensors": [
        {"station_id": s, "sensor_id": f"{s}-s", "expected_period_seconds": 3600,
         "active_from": None, "active_to": None} for s in stations]}


def weather_row(location: str, valid: int, available: int, values: dict[str, float | None],
                *, vintage: str | None = None) -> dict[str, Any]:
    """One weather product row holding a single vintage."""
    available_text = text_of(available)
    vintage_id = vintage or f"{location}|{valid}|{available}"
    variables = [
        {"name": n, "value": v, "unit": None, "usable": v is not None, "flags": []}
        for n, v in sorted(values.items())]
    return {
        "key": f"weather|{location}|{MODEL}|{text_of(valid)}", "location_id": location,
        "model": MODEL, "valid_time": text_of(valid),
        "vintages": [{
            "vintage_order": f"{available_text}|{available_text}|h", "vintage_id": vintage_id,
            "available_at": available_text, "collected_at": available_text,
            "issue_time": None, "variables": variables}],
        "date": text_of(valid)[:10],
    }


def synthetic_history(*, stations: int = 6, days: int = 10, seed: int = 7,
                      ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
    """``(pm25 rows, weather rows, station ids)``; deterministic."""
    rng = random.Random(seed)
    ids = station_ids(stations)
    pm25_rows, weather_rows = [], []
    for index, station in enumerate(ids):
        disturbance = 0.0
        base = 20.0 + 6 * index
        for n in range(days * 24):
            moment = START + timedelta(hours=n)
            hour_epoch = epoch(moment)
            wind = max(0.0, 3.0 + 2.0 * math.sin(n / 17.0 + index) + rng.gauss(0, 0.4))
            temperature = 12.0 + 6.0 * math.sin(2 * math.pi * (moment.hour - 9) / 24) + rng.gauss(0, 0.3)
            humidity = min(100.0, max(0.0, 60.0 - 2.0 * (temperature - 12.0) + rng.gauss(0, 2)))
            weather_rows.append(weather_row(f"loc:{station}", hour_epoch, hour_epoch + 1800, {
                "temperature_2m": temperature, "relative_humidity_2m": humidity,
                "surface_pressure": 1010.0 + rng.gauss(0, 2), "wind_speed_10m": wind,
                "wind_direction_10m": (n * 7.0 + index * 40) % 360, "precipitation": 0.0}))
            disturbance = 0.8 * disturbance + rng.gauss(0, 2.0)
            value = base + 8.0 * math.sin(2 * math.pi * (moment.hour - 6) / 24) - 1.5 * wind + disturbance
            missing = rng.random() < 0.03          # no product row at all
            unusable = rng.random() < 0.03         # product row with a null value
            if missing:
                continue
            usable = not unusable
            pm25_rows.append({
                "key": f"pm25|{station}|{text_of(hour_epoch)}", "station_id": station,
                "hour_start": text_of(hour_epoch),
                "value_ug_m3": max(1.0, value) if usable else None, "usable": usable,
                "reason": None if usable else "flatline", "coverage": 1.0 if usable else 0.0,
                "coverage_reason": None, "observation_count": 1, "usable_count": int(usable),
                "quality_flags": [] if usable else ["flatline"], "warnings": [],
                "date": text_of(hour_epoch)[:10],
            })
    return pm25_rows, weather_rows, ids


def write_products(spark: Any, directory: str, pm25_rows: list[dict[str, Any]],
                   weather_rows: list[dict[str, Any]]) -> str:
    """Write the two product tables the way the batch does; returns ``directory``."""
    for name, rows, schema in (("pm25_hourly", pm25_rows, PM25_SCHEMA),
                               ("weather", weather_rows, WEATHER_SCHEMA)):
        (spark.createDataFrame(rows, schema).repartition("date").write.mode("overwrite")
         .partitionBy("date").parquet(f"{directory}/{name}"))
    return directory


# --- Plain-Python fixtures for the storage and API tests (SYNTHETIC) -----------------------


def sample_card(model_id: str = "m-synthetic-1", *, promoted: bool = True,
                created: str = "2026-03-10T00:00:00+00:00") -> dict[str, Any]:
    """A minimal model card in the shape ``ml.train`` writes (SYNTHETIC numbers)."""
    horizons = [{"horizon_hours": h, "targets": 100, "persistence_n": 98,
                 "persistence_mae": 4.0 + h / 10, "persistence_rmse": 5.0 + h / 10,
                 "model_n": 100, "model_mae": 3.5 + h / 10, "model_rmse": 4.5 + h / 10,
                 "common_n": 98, "model_common_mae": 3.4 + h / 10,
                 "model_common_rmse": 4.4 + h / 10} for h in range(1, 25)]
    return {
        "schema": "model-card-v1", "model_id": model_id, "created_at": created,
        "synthetic": True, "artifact_path": f"/tmp/models/{model_id}/pipeline",
        "feature_version": "fv-synthetic",
        "promotion": {"promoted": promoted,
                      "serving_policy": "model" if promoted else "persistence"},
        "api_metrics": {"validation": horizons, "test": horizons},
    }


def prediction_row(station: str, origin: str, horizon: int, model_id: str, *,
                   value: float | None = 12.5, status: str = "ok",
                   policy: str = "model") -> dict[str, Any]:
    """One row as ``ml.predict`` produces it (ISO text times)."""
    from datetime import datetime, timedelta

    start = datetime.fromisoformat(origin)
    return {
        "station_id": station, "origin": origin, "horizon_hours": horizon, "model_id": model_id,
        "trained_model_id": model_id.removeprefix("persistence:"), "serving_policy": policy,
        "prediction_ug_m3": value, "valid_time": (start + timedelta(hours=horizon)).isoformat(),
        "input_cutoff": origin, "produced_at": origin, "quality_status": status,
        "feature_version": "fv-synthetic", "input_generation": "g1",
    }
