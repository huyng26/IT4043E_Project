"""Read-only probe: is modeled Open-Meteo PM2.5 complete, and close to OpenAQ?

Nothing is captured, staged or published. The probe calls the Air Quality API
directly, measures hourly completeness per grid point and, where an OpenAQ station
shares the point, compares the two series (bias, MAE, Pearson r) against the
"good enough" gate that decides whether fallback sources are needed.
"""

import json
import math
import statistics
from datetime import UTC, datetime, timedelta
from pathlib import Path

import requests

from collectors.air_quality import (
    BASE_URL,
    VARIABLE,
    _hour,
    compare_series,
    passes_gate,
    series_report,
)
from streaming.measurements import timestamp

HOUR = timedelta(hours=1)


def http_fetch(session=None):
    session = session or requests.Session()

    def fetch(point, domain, past_days):
        result = session.get(
            BASE_URL,
            params={
                "latitude": point["latitude"],
                "longitude": point["longitude"],
                "hourly": VARIABLE,
                "timezone": "GMT",
                "timeformat": "iso8601",
                "domains": domain,
                "past_days": past_days,
                "forecast_days": 1,
            },
            headers={"User-Agent": "urban-air-quality/0.1 (academic collector)"},
            timeout=(5, 30),
        )
        result.raise_for_status()
        return result.json()

    return fetch


def distance_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def load_points(path):
    """``[{name, country_code, latitude, longitude, [station_id]}]`` from a JSON file."""
    rows = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(rows, dict):
        rows = rows.get("cities", [])
    points = []
    for row in rows:
        lat, lon = row["latitude"], row["longitude"]
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError(f"invalid coordinates for {row.get('name')}")
        points.append({
            "location_id": row.get("location_id") or f"{row['name']}:{lat}:{lon}",
            "name": row["name"],
            "country_code": row.get("country_code"),
            "latitude": lat,
            "longitude": lon,
            "station_id": row.get("station_id"),
        })
    return points


def points_from_store(store, limit=0):
    """Grid points of enabled weather jobs, named after their OpenAQ city station."""
    db = store.mongodb.db
    jobs = db.collector_jobs.find(
        {"source": "open-meteo", "kind": "weather", "enabled": True}, {"payload": 1}
    ).sort("_id", 1)
    by_location = {}
    for mapping in db.station_weather.find({}, {"station_id": 1, "weather_location_id": 1}):
        if str(mapping.get("station_id", "")).startswith("openaq:"):
            by_location.setdefault(mapping["weather_location_id"], mapping["station_id"])
    points = []
    for job in jobs:
        location_id = job["payload"]["location_id"]
        location = db.weather_locations.find_one({"_id": location_id})
        if location is None:
            continue
        station_id = by_location.get(location_id)
        station = (
            db.stations.find_one(
                {"_id": station_id}, {"name": 1, "locality": 1, "country_code": 1}
            )
            if station_id
            else None
        ) or {}
        points.append({
            "location_id": location_id,
            "name": station.get("locality") or station.get("name") or location_id,
            "country_code": station.get("country_code"),
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "station_id": station_id,
        })
        if limit and len(points) >= limit:
            break
    return points


def openaq_reference(serving_db, station_id, start, end):
    """Usable hourly OpenAQ µg/m³ values of one station, keyed by aware UTC hour."""
    reference = {}
    for row in serving_db.measurements.find(
        {
            "station_id": station_id,
            "parameter": "pm25",
            "period_start": {"$gte": start, "$lt": end},
        },
        {"period_start": 1, "value_ug_m3": 1, "quality_flags": 1},
    ):
        if row.get("quality_flags") or row.get("value_ug_m3") is None:
            continue
        hour = row["period_start"]
        if hour.tzinfo is None:
            hour = hour.replace(tzinfo=UTC)
        reference[hour.astimezone(UTC)] = row["value_ug_m3"]
    return reference


def probe_point(fetch, point, *, domain, hours, end, reference=None):
    past_days = math.ceil(hours / 24) + 1
    start = end - hours * HOUR
    result = {key: point.get(key) for key in
              ("location_id", "name", "country_code", "latitude", "longitude", "station_id")}
    try:
        payload = fetch(point, domain, past_days)
        if payload.get("utc_offset_seconds") != 0:
            raise ValueError("response is not in UTC")
        hourly = payload.get("hourly") or {}
        times, values = hourly.get("time") or [], hourly.get(VARIABLE) or []
        if len(times) != len(values):
            raise ValueError("pm2_5 array does not match time array")
    except (requests.RequestException, ValueError, KeyError, TypeError) as error:
        return {**result, "status": "error", "error": str(error)}
    result.update(series_report(times, values, start, end))
    result["status"] = "ok"
    result["unit"] = (payload.get("hourly_units") or {}).get(VARIABLE)
    if isinstance(payload.get("latitude"), (int, float)):
        result["grid_distance_km"] = round(distance_km(
            point["latitude"], point["longitude"],
            payload["latitude"], payload["longitude"]), 2)
    if reference is not None:
        model = {}
        for time_value, value in zip(times, values):
            hour = _hour(time_value)
            if start <= hour < end:  # later hours are forecasts
                model[hour] = value
        comparison = compare_series(reference, model)
        result["comparison"] = comparison
        result["gate"] = passes_gate(comparison, min_hours=min(72, hours // 2))
    return result


def summarize(rows):
    ok = [row for row in rows if row["status"] == "ok"]
    compared = [row for row in ok if row.get("comparison", {}).get("paired_hours")]
    gates = [row.get("gate") for row in compared]
    rs = [row["comparison"]["pearson_r"] for row in compared
          if row["comparison"]["pearson_r"] is not None]
    biases = [row["comparison"]["relative_bias"] for row in compared
              if row["comparison"]["relative_bias"] is not None]
    summary = {
        "points": len(rows),
        "errors": len(rows) - len(ok),
        "complete_points": sum(row["missing_hours"] == 0 for row in ok),
        "mean_completeness_percent": (
            statistics.fmean(row["completeness_percent"] for row in ok) if ok else None),
        "points_with_negative_values": sum(row["negative_values"] > 0 for row in ok),
        "compared_with_openaq": len(compared),
        "gate_pass": sum(gate is True for gate in gates),
        "gate_fail": sum(gate is False for gate in gates),
        "gate_insufficient_overlap": sum(gate is None for gate in gates),
        "median_pearson_r": statistics.median(rs) if rs else None,
        "median_relative_bias": statistics.median(biases) if biases else None,
    }
    decided = summary["gate_pass"] + summary["gate_fail"]
    if decided == 0:
        verdict = "undecided: no city has enough overlapping OpenAQ hours"
    elif summary["gate_pass"] / decided >= 0.6:
        verdict = "good enough: keep Open-Meteo as the primary PM2.5 source"
    else:
        verdict = "not good enough: build the OpenAQ > WAQI > Tomorrow.io fallback"
    summary["verdict"] = verdict
    return summary


def run_probe(points, fetch, *, domain="cams_global", hours=72, end=None,
              reference_for=None):
    end = end or datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    rows = []
    for point in points:
        reference = None
        if reference_for is not None and point.get("station_id"):
            reference = reference_for(point["station_id"], end - hours * HOUR, end)
        rows.append(probe_point(fetch, point, domain=domain, hours=hours, end=end,
                                reference=reference))
    return {
        "generated_at": timestamp(datetime.now(UTC)),
        "window": {"start": timestamp(end - hours * HOUR), "end": timestamp(end)},
        "domain": domain,
        "summary": summarize(rows),
        "points": rows,
    }
