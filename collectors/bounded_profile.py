"""Validate an explicit station and history selection before collection starts."""

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from models import utc_time


@dataclass(frozen=True)
class StationSelection:
    location_id: int
    sensor_ids: tuple[int, ...]


@dataclass(frozen=True)
class BoundedProfile:
    start: datetime
    end: datetime
    stations: tuple[StationSelection, ...]


def openaq_id(value: object, field: str) -> int:
    if not isinstance(value, str) or not re.fullmatch(r"openaq:[1-9][0-9]*", value):
        raise ValueError(f"{field} must be a source-qualified OpenAQ ID, such as openaq:7")
    return int(value.removeprefix("openaq:"))


def load_bounded_profile(path: str | Path, *, history_days: int, current: datetime) -> BoundedProfile:
    profile = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(profile, dict) or profile.keys() != {"schema_version", "start", "end", "stations"}:
        raise ValueError("bounded profile requires exactly schema_version, start, end and stations")
    if type(profile["schema_version"]) is not int or profile["schema_version"] != 1:
        raise ValueError("bounded profile schema_version must be 1")

    start, end = (utc_time(profile[field], field) for field in ("start", "end"))
    if not start < end <= current:
        raise ValueError("bounded profile requires start < end <= current UTC time")
    if end - start > timedelta(days=history_days):
        raise ValueError(f"bounded history exceeds the configured {history_days} days")
    if any(time != time.replace(minute=0, second=0, microsecond=0) for time in (start, end)):
        raise ValueError("bounded history must begin and end on UTC hour boundaries")

    rows = profile["stations"]
    if not isinstance(rows, list) or not rows:
        raise ValueError("bounded profile requires a nonempty stations list")
    stations, seen_stations, seen_sensors = [], set(), set()
    for row in rows:
        if not isinstance(row, dict) or row.keys() != {"station_id", "sensor_ids"}:
            raise ValueError("each station requires exactly station_id and sensor_ids")
        location_id = openaq_id(row["station_id"], "station_id")
        if location_id in seen_stations:
            raise ValueError(f"duplicate station_id openaq:{location_id}")
        seen_stations.add(location_id)
        if not isinstance(row["sensor_ids"], list) or not row["sensor_ids"]:
            raise ValueError(f"station openaq:{location_id} requires a nonempty sensor_ids list")
        sensors = []
        for value in row["sensor_ids"]:
            sensor = openaq_id(value, "sensor_id")
            if sensor in seen_sensors:
                raise ValueError(f"duplicate sensor_id openaq:{sensor}")
            seen_sensors.add(sensor)
            sensors.append(sensor)
        stations.append(StationSelection(location_id, tuple(sensors)))
    return BoundedProfile(start, end, tuple(stations))
