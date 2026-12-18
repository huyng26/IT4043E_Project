"""Modeled Open-Meteo PM2.5 (CAMS) as a gap-free hourly source on the weather grid.

The Air Quality API returns model output for any coordinate, so every weather grid
point gets one modeled "station". Rows are ordinary MeasurementEvent v1 envelopes
(source ``open-meteo-aq``); only hours that have already ended are kept, so forecast
hours never enter the observation stream.
"""

import math
from datetime import timedelta

from collectors.storage import now
from models import MeasurementEvent
from streaming.measurements import timestamp, utc_time

BASE_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
SOURCE = "open-meteo-aq"
VARIABLE = "pm2_5"
DATA_KIND = "modeled_air_quality"
HOUR = timedelta(hours=1)


def location_key(location_id):
    """Grid key shared with weather: ``open-meteo:<hash>`` -> ``<hash>``."""
    return location_id.split(":", 1)[1] if ":" in location_id else location_id


def station_id(location_id):
    return f"{SOURCE}:{location_key(location_id)}"


def sensor_id(location_id, domain):
    # Unique per grid point: the serving sensors collection is keyed by source:sensor.
    return f"{location_key(location_id)}:{VARIABLE}:{domain}"


def request_params(location, settings, *, start_date=None, end_date=None):
    params = {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "hourly": VARIABLE,
        "timezone": "GMT",
        "timeformat": "iso8601",
        "domains": settings["domain"],
    }
    if start_date is not None:
        params.update(start_date=start_date, end_date=end_date)
    else:
        # forecast_days=0 stops at yesterday 23:00; 1 includes today's ended hours.
        # The adapter drops every hour that has not ended yet.
        params.update(past_days=settings["past_days"], forecast_days=1)
    return params


def fetch_air_quality(http, location, settings, *, start_date=None, end_date=None):
    days = settings["past_days"]
    if start_date is not None:
        days = (end_date - start_date).days + 1
        start_date, end_date = start_date.isoformat(), end_date.isoformat()
    return http.get(
        BASE_URL,
        request_params(location, settings, start_date=start_date, end_date=end_date),
        context={
            "kind": "air_quality",
            "location": location,
            "domain": settings["domain"],
        },
        request_units=max(1, math.ceil(days / 14)),
    )


def modeled_station(location, domain, origin=None):
    """Catalog payload for the modeled station of one grid point."""
    origin = origin or {}
    locality = origin.get("locality")
    label = locality or origin.get("name") or location["location_id"]
    return {
        "station_id": station_id(location["location_id"]),
        "sensor_id": sensor_id(location["location_id"], domain),
        "source": SOURCE,
        "domain": domain,
        "is_modeled": True,
        "location_id": location["location_id"],
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "name": f"{label} (modeled PM2.5)",
        "country_code": origin.get("country_code"),
        "city_id": origin.get("city_id"),
        "locality": locality,
        "timezone": origin.get("timezone"),
        "derived_from_station": origin.get("_id"),
    }


def _hour(value):
    if not isinstance(value, str):
        raise ValueError("Open-Meteo time must be a string")
    moment = utc_time(value + "Z" if len(value) in (16, 19) else value, "air quality time")
    if moment.minute or moment.second or moment.microsecond:
        raise ValueError("Open-Meteo air quality times must be whole UTC hours")
    return moment


def adapt_air_quality(response, location, domain, ingested_at=None):
    """Lossless envelopes for every completed hour; later hours are forecasts."""
    payload = response.payload
    if not isinstance(payload, dict) or payload.get("utc_offset_seconds") != 0:
        raise ValueError("Open-Meteo air quality response must use UTC")
    hourly, units = payload.get("hourly"), payload.get("hourly_units")
    if not isinstance(hourly, dict) or not isinstance(units, dict):
        raise ValueError("Open-Meteo air quality hourly data and units required")
    times, values = hourly.get("time"), hourly.get(VARIABLE)
    if not isinstance(times, list) or not times:
        raise ValueError("Open-Meteo air quality time array must be nonempty")
    if not isinstance(values, list) or len(values) != len(times):
        raise ValueError("Open-Meteo pm2_5 array must match the time array")
    unit = units.get(VARIABLE)
    if not isinstance(unit, str) or not unit:
        raise ValueError("Open-Meteo pm2_5 unit is required")
    metadata = {key: value for key, value in payload.items() if key != "hourly"}
    ingested = ingested_at or now()
    seen, envelopes = set(), []
    for time_value, value in zip(times, values):
        start = _hour(time_value)
        if start in seen:
            raise ValueError("Open-Meteo air quality times must be unique")
        seen.add(start)
        if start + HOUR > response.collected_at:
            continue
        envelope = {
            "schema_version": 1,
            "source": SOURCE,
            "station_id": station_id(location["location_id"]),
            "sensor_id": sensor_id(location["location_id"], domain),
            "pollutant": "pm25",
            "value": value,
            "unit": unit,
            "period_start": timestamp(start),
            "period_end": timestamp(start + HOUR),
            # "Modeled" is a property of the source, not a quality defect: no flag.
            "source_flags": [],
            "provider_payload": {
                "data_kind": DATA_KIND,
                "domain": domain,
                "location_id": location["location_id"],
                "metadata": metadata,
                "hourly": {"time": time_value, VARIABLE: value},
            },
            "collected_at": timestamp(response.collected_at),
            "ingested_at": timestamp(ingested),
        }
        event = MeasurementEvent.from_dict(envelope)
        envelope.update(event_id=event.event_id, revision_hash=event.revision_hash)
        envelopes.append(envelope)
    return envelopes


def series_report(times, values, start, end):
    """Hourly completeness of one modeled series over [start, end)."""
    by_hour = {}
    for time_value, value in zip(times, values):
        by_hour[_hour(time_value)] = value
    expected = int((end - start) / HOUR)
    present = negatives = 0
    missing = []
    for index in range(expected):
        hour = start + index * HOUR
        value = by_hour.get(hour)
        if value is None or type(value) not in (int, float) or not math.isfinite(value):
            missing.append(timestamp(hour))
            continue
        present += 1
        negatives += value < 0
    return {
        "expected_hours": expected,
        "present_hours": present,
        "missing_hours": len(missing),
        "negative_values": negatives,
        "completeness_percent": 100 * present / expected if expected else None,
        "first_missing": missing[:5],
    }


def compare_series(reference, candidate):
    """Agreement of a modeled series with station observations on shared hours.

    Both arguments map hour -> µg/m³. Returns bias, MAE, relative bias and Pearson r.
    """
    hours = sorted(
        hour
        for hour in reference.keys() & candidate.keys()
        if reference[hour] is not None and candidate[hour] is not None
    )
    count = len(hours)
    if count == 0:
        return {"paired_hours": 0, "bias": None, "mae": None,
                "relative_bias": None, "pearson_r": None}
    ref = [float(reference[hour]) for hour in hours]
    cand = [float(candidate[hour]) for hour in hours]
    diffs = [c - r for r, c in zip(ref, cand)]
    mean_ref, mean_cand = math.fsum(ref) / count, math.fsum(cand) / count
    cov = math.fsum((r - mean_ref) * (c - mean_cand) for r, c in zip(ref, cand))
    var_r = math.fsum((r - mean_ref) ** 2 for r in ref)
    var_c = math.fsum((c - mean_cand) ** 2 for c in cand)
    return {
        "paired_hours": count,
        "bias": math.fsum(diffs) / count,
        "mae": math.fsum(abs(d) for d in diffs) / count,
        "relative_bias": (math.fsum(diffs) / count) / mean_ref if mean_ref else None,
        "pearson_r": cov / math.sqrt(var_r * var_c) if var_r and var_c else None,
    }


def passes_gate(comparison, *, min_hours=72, min_r=0.6, max_relative_bias=0.3):
    """Whether the modeled series is good enough to stand in for a station."""
    if comparison["paired_hours"] < min_hours:
        return None
    r, bias = comparison["pearson_r"], comparison["relative_bias"]
    return bool(r is not None and r >= min_r and bias is not None
                and abs(bias) <= max_relative_bias)
