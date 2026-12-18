"""One continuous PM2.5 series per city from the source cascade.

Every station is linked to one city grid point (its ``station_weather`` weather
location): the OpenAQ city station, the nearest WAQI station and the modeled
Open-Meteo point. For each hour the fused series takes the usable value of the
highest-priority source that has one:

    openaq (measured)  >  waqi (measured, AQI converted)  >  open-meteo-aq (modeled)

Values are never averaged across sources. Each fused row keeps the source and
station it came from, so consumers can weigh or exclude modeled hours.
"""

from collections.abc import Iterable, Mapping
from typing import Any

SOURCE_PRIORITY = {"openaq": 0, "waqi": 1, "open-meteo-aq": 2}
FUSED_PREFIX = "fused:"


def source_of(station_id: str) -> str:
    return station_id.split(":", 1)[0]


def priority(station_id: str) -> int:
    """Cascade rank of a station; unknown sources rank after every known one."""
    return SOURCE_PRIORITY.get(source_of(station_id), len(SOURCE_PRIORITY))


def fused_station_id(location_id: str) -> str:
    """``open-meteo:<hash>`` -> ``fused:<hash>`` (the city grid point's key)."""
    key = location_id.split(":", 1)[1] if ":" in location_id else location_id
    return FUSED_PREFIX + key


def fuse_hours(rows: Iterable[Mapping[str, Any]], *, location_id: str) -> list[dict[str, Any]]:
    """Best row per ``hour_start`` from the member stations' hourly rows.

    A usable row always beats an unusable one; among equals the cascade rank wins,
    then the station id (deterministic). Hours where no member reports anything
    are absent, exactly as in a single-station series.
    """
    best: dict[Any, tuple[tuple[int, int, str], Mapping[str, Any]]] = {}
    for row in rows:
        rank = (0 if row.get("usable") else 1, priority(row["station_id"]), row["station_id"])
        hour = row["hour_start"]
        if hour not in best or rank < best[hour][0]:
            best[hour] = (rank, row)
    fused_id = fused_station_id(location_id)
    result = []
    for hour in sorted(best):
        row = best[hour][1]
        result.append({
            **row,
            "key": f"pm25|{fused_id}|{row['key'].rsplit('|', 1)[-1]}" if row.get("key") else None,
            "station_id": fused_id,
            "source": source_of(row["station_id"]),
            "source_station_id": row["station_id"],
        })
    return result


def source_shares(rows: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    """Usable fused hours per source (how much the cascade relied on each tier)."""
    counts: dict[str, int] = {}
    for row in rows:
        if row.get("usable"):
            counts[row["source"]] = counts.get(row["source"], 0) + 1
    return counts
