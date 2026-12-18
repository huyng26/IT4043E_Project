"""WAQI (aqicn.org) nearest-station PM2.5, second in the source cascade.

The feed returns the station nearest to a coordinate with ``iaqi.pm25.v`` as a
US EPA **AQI sub-index**, not a concentration. The adapter keeps the AQI in the
provider payload and converts it back to µg/m³ with the EPA PM2.5 breakpoints
(the scale aqicn.org publishes). The feed only has the current hour, so the job
polls hourly; a missed hour cannot be refilled from WAQI (Open-Meteo covers it).

Time convention: ``data.time.iso`` is the station's local reporting hour with its
offset. It is treated as the end of an hourly average (hour-ending), the common
convention of the agencies WAQI aggregates.
"""

import math
from datetime import timedelta

from collectors.storage import now
from models import MeasurementEvent
from streaming.measurements import timestamp, utc_time

BASE_URL = "https://api.waqi.info"
SOURCE = "waqi"
HOUR = timedelta(hours=1)
# Some networks (AirNow, Thai PCD, ...) stamp the newest reading with the end of
# the hour still in progress, up to an hour after collection. Such a stamp is
# capped at the last completed hour; a stamp further ahead is a broken clock.
AHEAD_TOLERANCE = timedelta(minutes=65)
CONVERSION = "us_epa_pm25_aqi_inverse_2012"
# (AQI, µg/m³) knots of the EPA PM2.5 index; linear between knots. The one-unit
# steps between categories (50 -> 51) interpolate across the 0.1 µg/m³ gap.
AQI_KNOTS = (
    (0, 0.0), (50, 12.0), (51, 12.1), (100, 35.4), (101, 35.5), (150, 55.4),
    (151, 55.5), (200, 150.4), (201, 150.5), (300, 250.4), (301, 250.5),
    (400, 350.4), (401, 350.5), (500, 500.4),
)
# Only fields that describe the PM2.5 reading enter the revision: other pollutants,
# forecasts and debug timestamps change between polls without changing it.
STABLE_FIELDS = ("idx", "city", "time", "attributions")


def aqi_to_concentration(aqi):
    """PM2.5 µg/m³ for an EPA AQI value; None above the index's 500 ceiling."""
    if type(aqi) not in (int, float) or not math.isfinite(aqi) or aqi < 0:
        raise ValueError("WAQI pm25 AQI must be a finite non-negative number")
    for (i_low, c_low), (i_high, c_high) in zip(AQI_KNOTS, AQI_KNOTS[1:]):
        if i_low <= aqi <= i_high:
            return round(c_low + (aqi - i_low) * (c_high - c_low) / (i_high - i_low), 1)
    return None


def distance_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def fetch_feed(http, location, max_distance_km):
    return http.get(
        f"{BASE_URL}/feed/geo:{location['latitude']};{location['longitude']}/",
        {},
        context={"kind": "waqi", "location": location, "max_distance_km": max_distance_km},
    )


def station_id(idx):
    return f"{SOURCE}:{idx}"


def parse_feed(payload):
    """The ``data`` object of an ``ok`` feed; WAQI reports errors with HTTP 200."""
    if not isinstance(payload, dict):
        raise ValueError("WAQI response must be an object")
    if payload.get("status") != "ok":
        raise ValueError(f"WAQI error: {payload.get('data') or payload.get('message')}")
    data = payload.get("data")
    if not isinstance(data, dict) or type(data.get("idx")) is not int:
        raise ValueError("WAQI feed requires data.idx")
    geo = (data.get("city") or {}).get("geo")
    if (
        not isinstance(geo, list)
        or len(geo) != 2
        or any(type(v) not in (int, float) or not math.isfinite(v) for v in geo)
    ):
        raise ValueError("WAQI feed requires data.city.geo [lat, lon]")
    return data


def station_metadata(data, location, origin=None):
    """Catalog payload linking a WAQI station to the city grid point it serves."""
    origin = origin or {}
    lat, lon = data["city"]["geo"]
    return {
        "station_id": station_id(data["idx"]),
        "sensor_id": f"{data['idx']}:pm25",
        "source": SOURCE,
        "domain": "station",
        "is_modeled": False,
        "location_id": location["location_id"],
        "latitude": lat,
        "longitude": lon,
        "name": data["city"].get("name") or station_id(data["idx"]),
        "country_code": origin.get("country_code"),
        "city_id": origin.get("city_id"),
        "locality": origin.get("locality"),
        "timezone": origin.get("timezone"),
        "derived_from_station": origin.get("_id"),
        "url": data["city"].get("url"),
        "attributions": [
            {k: a.get(k) for k in ("name", "url")}
            for a in data.get("attributions") or []
            if isinstance(a, dict)
        ],
    }


def adapt_feed(response, location, max_distance_km, ingested_at=None):
    """``(envelopes, data, status)``; status explains an empty result."""
    data = parse_feed(response.payload)
    lat, lon = data["city"]["geo"]
    distance = distance_km(location["latitude"], location["longitude"], lat, lon)
    if distance > max_distance_km:
        return [], data, f"nearest station {distance:.1f} km away"
    pm25 = (data.get("iaqi") or {}).get("pm25")
    aqi = pm25.get("v") if isinstance(pm25, dict) else None
    if aqi is None or aqi == "-":
        return [], data, "station reports no pm25"
    time = data.get("time") or {}
    if not isinstance(time.get("iso"), str):
        raise ValueError("WAQI feed requires data.time.iso")
    observed = utc_time(time["iso"], "WAQI time")
    end = observed.replace(minute=0, second=0, microsecond=0)
    clamped = end > response.collected_at
    if clamped:
        if end - response.collected_at > AHEAD_TOLERANCE:
            ahead = (end - response.collected_at).total_seconds() / 3600
            return [], data, f"station clock {ahead:.1f} h ahead"
        end = response.collected_at.replace(minute=0, second=0, microsecond=0)
    value = aqi_to_concentration(aqi)
    stable = {k: data[k] for k in STABLE_FIELDS if k in data}
    stable["iaqi"] = {"pm25": pm25}
    envelope = {
        "schema_version": 1,
        "source": SOURCE,
        "station_id": station_id(data["idx"]),
        "sensor_id": f"{data['idx']}:pm25",
        "pollutant": "pm25",
        "value": value,
        "unit": "µg/m³",
        "period_start": timestamp(end - HOUR),
        "period_end": timestamp(end),
        "source_flags": [],
        "provider_payload": {
            "data_kind": "aqi_station",
            "aqi": aqi,
            "conversion": CONVERSION,
            "time_convention": "hour_ending",
            "time_floored": not clamped and observed != end,
            "time_clamped": clamped,
            "above_scale": value is None,
            "data": stable,
        },
        "collected_at": timestamp(response.collected_at),
        "ingested_at": timestamp(ingested_at or now()),
    }
    event = MeasurementEvent.from_dict(envelope)
    envelope.update(event_id=event.event_id, revision_hash=event.revision_hash)
    return [envelope], data, "ok"
