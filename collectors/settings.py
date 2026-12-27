"""Validated global collection policy; credentials live only in the environment."""

import json
import math
import os
from pathlib import Path

from dotenv import load_dotenv


def load_settings(path=None):
    load_dotenv()
    config = json.loads(
        Path(
            path or os.getenv("COLLECTOR_CONFIG", "config/collectors.json")
        ).read_text()
    )
    if config.get("schema_version") != 2 or config.get("scope") != "global":
        raise ValueError("collector config must use schema_version 2 and scope global")
    aq, weather, scheduler = config["openaq"], config["weather"], config["scheduler"]
    for section, fields in (
        (
            aq,
            (
                "catalog_interval_seconds",
                "latest_interval_seconds",
                "latest_lookback_hours",
                "reconcile_interval_seconds",
                "worker_count",
                "bootstrap_hours",
                "lookback_hours",
                "window_hours",
                "history_days",
            ),
        ),
        (weather, ("poll_seconds", "worker_count", "forecast_days")),
        (scheduler, ("idle_seconds", "lease_seconds", "retry_seconds")),
    ):
        for field in fields:
            if type(section[field]) is not int or section[field] < 1:
                raise ValueError(f"{field} must be a positive integer")
    for field in ("pm25_only", "one_station_per_city"):
        value = aq.setdefault(field, False)
        if type(value) is not bool:
            raise ValueError(f"{field} must be boolean")
    active_days = aq.setdefault("active_within_days", 0)
    if type(active_days) is not int or active_days < 0:
        raise ValueError("active_within_days must be a non-negative integer")
    station_ids = aq.setdefault("station_ids", [])
    if (
        not isinstance(station_ids, list)
        or not all(isinstance(i, str) and i.startswith("openaq:") for i in station_ids)
        or len(set(station_ids)) != len(station_ids)
    ):
        raise ValueError("station_ids must be a list of unique 'openaq:<id>' strings")
    if station_ids and not (aq["pm25_only"] or aq["one_station_per_city"]):
        raise ValueError("station_ids needs pm25_only or one_station_per_city")
    if type(aq["page_size"]) is not int or not 1 <= aq["page_size"] <= 1000:
        raise ValueError("page_size must be 1..1000")
    if scheduler["lease_seconds"] < 30:
        raise ValueError("lease_seconds must be at least 30")
    if (
        type(weather["past_days"]) is not int
        or not 0 <= weather["past_days"] <= 92
        or weather["forecast_days"] > 16
    ):
        raise ValueError("weather past_days must be 0..92, forecast_days 1..16")
    if (
        type(weather["coordinate_precision"]) is not int
        or not 0 <= weather["coordinate_precision"] <= 6
    ):
        raise ValueError("coordinate_precision must be 0..6")
    if type(weather["enabled"]) is not bool:
        raise ValueError("weather.enabled must be boolean")
    if (
        not isinstance(weather["model"], str)
        or not weather["model"]
        or "," in weather["model"]
    ):
        raise ValueError("configure one explicit weather model")
    air_quality_settings(config)
    waqi_settings(config)
    for location in weather.get("locations", []):
        coordinates(location["latitude"], location["longitude"])
        if not isinstance(location["location_id"], str) or not location["location_id"]:
            raise ValueError("manual weather locations need a location_id")
    return config


AIR_QUALITY_DEFAULTS = {
    "enabled": False,
    "domain": "cams_global",
    "poll_seconds": 21600,
    "past_days": 3,
    "worker_count": 1,
    "daily_request_budget": 10000,
}


def air_quality_settings(config):
    """Modeled Open-Meteo PM2.5 on the weather grid; shares the open-meteo budget."""
    section = config.setdefault("air_quality", {})
    for key, value in AIR_QUALITY_DEFAULTS.items():
        section.setdefault(key, value)
    if type(section["enabled"]) is not bool:
        raise ValueError("air_quality.enabled must be boolean")
    if section["enabled"] and not config["weather"]["enabled"]:
        raise ValueError("air_quality reuses the weather grid; enable weather too")
    if section["domain"] not in ("cams_global", "cams_europe", "auto"):
        raise ValueError("air_quality.domain must be cams_global, cams_europe or auto")
    for field in ("poll_seconds", "worker_count", "daily_request_budget"):
        if type(section[field]) is not int or section[field] < 1:
            raise ValueError(f"air_quality.{field} must be a positive integer")
    if type(section["past_days"]) is not int or not 1 <= section["past_days"] <= 92:
        raise ValueError("air_quality.past_days must be 1..92")
    # Polls must overlap so a missed poll never leaves an hour uncollected.
    if section["poll_seconds"] >= section["past_days"] * 86400:
        raise ValueError("air_quality.poll_seconds must be shorter than past_days")
    return section


WAQI_DEFAULTS = {
    "enabled": False,
    "poll_seconds": 3600,
    "worker_count": 1,
    "max_distance_km": 25,
}


def waqi_settings(config):
    """WAQI nearest-station feed per city grid point (token in WAQI_TOKEN)."""
    section = config.setdefault("waqi", {})
    for key, value in WAQI_DEFAULTS.items():
        section.setdefault(key, value)
    if type(section["enabled"]) is not bool:
        raise ValueError("waqi.enabled must be boolean")
    if section["enabled"] and not config["weather"]["enabled"]:
        raise ValueError("waqi links stations to the weather grid; enable weather too")
    for field in ("poll_seconds", "worker_count"):
        if type(section[field]) is not int or section[field] < 1:
            raise ValueError(f"waqi.{field} must be a positive integer")
    # The feed has only the current hour: slower polls would leave hourly gaps.
    if section["poll_seconds"] > 3600:
        raise ValueError("waqi.poll_seconds must be at most 3600")
    distance = section["max_distance_km"]
    if type(distance) not in (int, float) or not 0 < distance <= 200:
        raise ValueError("waqi.max_distance_km must be in (0, 200]")
    return section


def daily_requests(config, locations):
    """Open-Meteo calls per day for weather plus air quality over ``locations``."""
    total = locations * math.ceil(86400 / config["weather"]["poll_seconds"])
    if config.get("air_quality", {}).get("enabled"):
        total += locations * math.ceil(86400 / config["air_quality"]["poll_seconds"])
    return total


def coordinates(latitude, longitude):
    if any(
        type(value) not in (int, float) or not math.isfinite(value)
        for value in (latitude, longitude)
    ):
        raise ValueError("coordinates must be finite numbers")
    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        raise ValueError("coordinates out of range")
