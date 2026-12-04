"""History-based flatline/spike warnings (P2.5), versioned as ``warnings-v1``.

Warnings are advisory. They never change a decision's usability, never replace
an observed value and never claim a repair: a plausible extreme pollution episode
must stay in the data even when it is flagged as a spike.

A point is compared only with *prior available* points of the same series:

* PM2.5 series are ``(station_id, sensor_id)`` ordered by ``period_start``; a
  prior point must also have been collected no later than the current one;
* weather series are ``(location_id, model, variable)`` ordered by ``valid_time``;
  a prior vintage must have been available no later than the current one.

Only current, usable values form the reference window. Too few prior values
produce ``insufficient_history`` instead of a fabricated score.

Spike score is a robust z-score ``|x - median| / max(1.4826 * MAD, min_scale)``.
A flatline is ``flatline_length`` values on consecutive hours that are all equal
within ``flatline_tolerance`` (the current one included).
"""

import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import datetime, timedelta
from typing import Any

from models import utc_time

WARNING_VERSION = "warnings-v1"
DEFAULT_WARNING_CONFIG: dict[str, Any] = {
    "version": WARNING_VERSION,
    "window": 6,
    "min_history": 3,
    "max_lookback_hours": 24,
    "spike_threshold": 5.0,
    "min_scale": 1.0,
    "flatline_length": 4,
    "flatline_tolerance": 0.0,
    # Long runs of 0 mm rain are ordinary; never call them sensor flatlines.
    "flatline_exempt_variables": ["precipitation"],
}
STATUSES = ("ok", "spike", "flatline", "insufficient_history")
_HOUR = timedelta(hours=1)


def validate_warning_config(config: Mapping[str, Any] | None) -> dict[str, Any]:
    merged = {**DEFAULT_WARNING_CONFIG, **(config or {})}
    unknown = set(merged) - set(DEFAULT_WARNING_CONFIG)
    if unknown:
        raise ValueError("unknown warning settings: " + ", ".join(sorted(unknown)))
    if merged["version"] != WARNING_VERSION:
        raise ValueError(f"warning version must be {WARNING_VERSION}")
    for name in ("window", "min_history", "max_lookback_hours", "flatline_length"):
        if type(merged[name]) is not int or merged[name] < 1:
            raise ValueError(f"{name} must be a positive integer")
    if merged["min_history"] > merged["window"]:
        raise ValueError("min_history cannot exceed window")
    if merged["flatline_length"] < 2:
        raise ValueError("flatline_length must be at least 2")
    for name in ("spike_threshold", "min_scale", "flatline_tolerance"):
        value = merged[name]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            raise ValueError(f"{name} must be a nonnegative finite number")
    if merged["min_scale"] <= 0 or merged["spike_threshold"] <= 0:
        raise ValueError("min_scale and spike_threshold must be positive")
    exempt = merged["flatline_exempt_variables"]
    if not isinstance(exempt, list) or any(not isinstance(v, str) for v in exempt):
        raise ValueError("flatline_exempt_variables must be a list of strings")
    return merged


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return float(ordered[middle])
    return (ordered[middle - 1] + ordered[middle]) / 2


def _points(current: Iterable[Mapping[str, Any]]):
    """Yield ``(series, time, availability, value, event_id, variable)``."""
    for decision in current:
        if decision.get("disposition") != "accepted":
            continue
        identity, stamps = decision["identity"], decision["timestamps"]
        if decision["domain"] == "pm25":
            if not decision["usable"]:
                continue
            yield (
                ("pm25", identity["station_id"], identity["sensor_id"], None),
                utc_time(identity["period_start"], "period_start"),
                utc_time(stamps["collected_at"], "collected_at"),
                float(decision["pm25"]["value_ug_m3"]),
                identity["event_id"],
                None,
            )
        else:
            for name, variable in decision["weather"]["variables"].items():
                if not variable["usable"]:
                    continue
                yield (
                    ("weather", identity["location_id"], identity["model"], name),
                    utc_time(identity["valid_time"], "valid_time"),
                    utc_time(stamps["available_at"], "available_at"),
                    float(variable["canonical_value"]),
                    identity["event_id"],
                    name,
                )


def compute_warnings(
    current: Iterable[Mapping[str, Any]], config: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """Assess every current usable value; return entries and status counts."""
    settings = validate_warning_config(config)
    series: dict[tuple, list[tuple[datetime, datetime, float, str, str | None]]] = defaultdict(list)
    for key, time, available, value, event_id, variable in _points(current):
        series[key].append((time, available, value, event_id, variable))
    entries: list[dict[str, Any]] = []
    lookback = timedelta(hours=settings["max_lookback_hours"])
    for key in sorted(series, key=lambda k: tuple("" if part is None else part for part in k)):
        points = sorted(series[key], key=lambda p: (p[0], p[1]))
        for index, (time, available, value, event_id, variable) in enumerate(points):
            prior = [
                p for p in points[:index]
                if p[0] < time and p[1] <= available and time - p[0] <= lookback
            ][-settings["window"]:]
            entry: dict[str, Any] = {
                "domain": key[0],
                "series": [part for part in key[1:3]],
                "variable": variable,
                "event_id": event_id,
                "time": time.isoformat().replace("+00:00", "Z"),
                "status": "ok",
                "score": None,
                "version": WARNING_VERSION,
            }
            if len(prior) < settings["min_history"]:
                entry["status"] = "insufficient_history"
                entries.append(entry)
                continue
            history = [p[2] for p in prior]
            median = _median(history)
            mad = _median([abs(v - median) for v in history])
            scale = max(1.4826 * mad, settings["min_scale"])
            entry["score"] = abs(value - median) / scale
            run = prior[-(settings["flatline_length"] - 1):]
            exempt = variable in settings["flatline_exempt_variables"]
            if entry["score"] > settings["spike_threshold"]:
                entry["status"] = "spike"
            elif (
                not exempt
                and len(run) == settings["flatline_length"] - 1
                and all(abs(p[2] - value) <= settings["flatline_tolerance"] for p in run)
                and all(
                    later - earlier == _HOUR
                    for earlier, later in zip([p[0] for p in run], [p[0] for p in run[1:]] + [time])
                )
            ):
                entry["status"] = "flatline"
            entries.append(entry)
    counts = {status: 0 for status in STATUSES}
    for entry in entries:
        counts[entry["status"]] += 1
    return {"version": WARNING_VERSION, "config": settings, "counts": counts, "entries": entries}
