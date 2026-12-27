"""Hourly PM2.5 kept from the global OpenAQ latest-value scan (``scanned_hours``).

Only the followed stations get their hourly history collected. The hourly scan still
brings the newest value of every station, and for a value stamped on the whole hour
that is the hourly mean the history endpoint reports later (18 and 24 December 2026:
over 99.6% identical). Those values are kept here, one per sensor and hour, so the
other stations keep a chart. They pass no quality rules and no batch reads them; the
API shows them only for hours the serving layer has no row for (``execution: scan``).
"""

import math
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

SCANNED = "scanned_hours"
HOUR = timedelta(hours=1)
UNIT = "µg/m³"
MAX_VALUE = 5000
KEEP_DAYS = 100  # the longest chart is 90 days


def _aware(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _text(value: datetime) -> str:
    return _aware(value).isoformat(timespec="microseconds")


def scanned_hour(*, station_id: str, sensor_id: str, parameter: str, unit: str | None, value: Any,
                 observed_at: datetime, collected_at: datetime) -> dict[str, Any] | None:
    """The document of one scanned value, or None when it is not a usable hourly PM2.5 value."""
    end = _aware(observed_at)
    if (
        parameter != "pm25" or unit != UNIT
        or type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value <= MAX_VALUE
        or end.minute or end.second or end.microsecond  # an instant, not an hourly mean
    ):
        return None
    start = end - HOUR
    return {
        "_id": f"{sensor_id}|{start:%Y-%m-%dT%H}",
        "schema_version": 2,
        "station_id": station_id,
        "sensor_id": sensor_id,
        "hour_start": start,
        "value_ug_m3": float(value),
        "collected_at": _aware(collected_at),
        "scan_order": _text(collected_at),
    }


def _rows(station_id: str, documents: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """One API row per hour, oldest first: the mean over the station's sensors."""
    hours: dict[datetime, list[float]] = {}
    for document in documents:
        hours.setdefault(_aware(document["hour_start"]), []).append(document["value_ug_m3"])
    return [{
        "key": f"pm25|{station_id}|{_text(hour)}",
        "station_id": station_id,
        "hour_start": hour,
        "value_ug_m3": sum(values) / len(values),
        "usable": True,
        "status": "ready",
        "reason": None,
        "coverage": None,
        "coverage_reason": "hourly_scan",
        "observation_count": len(values),
        "warnings": [],
        "execution": "scan",
        "generation_id": None,
        "dependency_version": None,
        "rule_version": None,
    } for hour, values in sorted(hours.items())]


def _hour(row: Mapping[str, Any]) -> datetime:
    value = row["hour_start"]
    return _aware(datetime.fromisoformat(value) if isinstance(value, str) else value)


def _cursor_hour(cursor: str) -> datetime:
    return _aware(datetime.fromisoformat(cursor.split("~", 2)[1]))


def fill_history(database: Any, result: Mapping[str, Any], *, station_id: str, start: datetime,
                 end: datetime, limit: int, after: str | None) -> dict[str, Any]:
    """Add scanned hours to one page of ``ServingResolver.history``.

    The resolver's rows always win. A page covers the hours after ``after`` up to its
    own last hour, or to ``end`` on the last page; cursors keep the resolver's format.
    """
    result = dict(result)
    if result["status"] not in ("ready", "empty", "unavailable"):
        return result  # a stale page restarts; recomputing keeps its own meaning
    window: dict[str, Any] = {"$gte": _aware(start), "$lt": _aware(end)}
    if after is not None:
        window["$gte"] = max(window["$gte"], _cursor_hour(after) + HOUR)
    if result["next_after"] is not None:
        window["$lt"] = min(window["$lt"], _cursor_hour(result["next_after"]) + HOUR)
    taken = {_hour(row) for row in result["rows"]}
    added = [row for row in _rows(station_id, database.scanned_hours.find(
        {"station_id": station_id, "hour_start": window})) if row["hour_start"] not in taken]
    if not added:
        return result
    rows = sorted([*result["rows"], *added], key=_hour)
    if len(rows) > limit:
        rows = rows[:limit]
        result["next_after"] = f"{result['generation_id'] or ''}~{_text(_hour(rows[-1]))}~"
    return {**result, "rows": rows, "status": "ready", "reason": None}


def fill_latest(database: Any, result: Mapping[str, Any], *, station_id: str) -> dict[str, Any]:
    """Use the newest scanned hour when it is later than the resolver's newest rows."""
    result = dict(result)
    newest = next(iter(database.scanned_hours.find({"station_id": station_id})
                       .sort([("hour_start", -1)]).limit(1)), None)
    if newest is None:
        return result
    row = _rows(station_id, database.scanned_hours.find(
        {"station_id": station_id, "hour_start": newest["hour_start"]}))[0]
    for field in ("latest_observation", "latest_usable"):
        if result[field] is None or _hour(result[field]) < row["hour_start"]:
            result[field] = row
            if result["status"] in ("empty", "unavailable"):
                result.update(status="ready", reason=None)
    return result
