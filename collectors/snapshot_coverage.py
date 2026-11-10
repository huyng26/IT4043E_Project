"""Offline coverage diagnostics for verified multisource snapshots."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta

from models import timestamp
from streaming.measurements import current_measurements, parse_measurement
from streaming.quality.coverage import (
    SUPPORTED_CADENCE_SECONDS,
    expected_sensor_hours,
    parse_catalog,
    summarize_coverage,
)

HOUR = timedelta(hours=1)


@dataclass
class PM25Coverage:
    report: dict
    usable_station_hours: dict[str, set[datetime]]


def _sensor_key(row):
    return row["station_id"], row["sensor_id"]


def _missing_intervals(expected, observations):
    observed = {row["period_start"] for row in observations}
    intervals = []
    for row in expected:
        hour = row["hour"]
        if hour in observed:
            continue
        if intervals and intervals[-1][1] == hour:
            intervals[-1][1] = hour + HOUR
        else:
            intervals.append([hour, hour + HOUR])
    return [{"start": timestamp(start), "end": timestamp(end)} for start, end in intervals]


def pm25_coverage(envelopes, catalog, *, start, end):
    """Count distinct current hourly observations against independently known cadence."""
    sensors = parse_catalog(catalog)
    expected = defaultdict(list)
    for row in expected_sensor_hours(sensors, window_start=start, window_end=end):
        expected[_sensor_key(row)].append(row)

    grouped = defaultdict(list)
    periods = defaultdict(Counter)
    outside_window = 0
    current = current_measurements([parse_measurement(envelope) for envelope in envelopes])
    for row in current:
        if not start <= row.period_start < row.period_end <= end:
            outside_window += 1
            continue
        key = row.station_id, row.sensor_id
        periods[key][str((row.period_end - row.period_start).total_seconds())] += 1
        if "unsupported_reporting_period" not in row.quality_flags:
            grouped[key].append({"station_id": row.station_id, "sensor_id": row.sensor_id,
                                 "period_start": row.period_start, "usable": not row.quality_flags})

    rows = []
    station_hours = defaultdict(set)
    hourly_observations, hourly_expected = [], []
    for sensor in sensors:
        key = _sensor_key(sensor)
        observations, expected_hours = grouped[key], expected[key]
        cadence = sensor["expected_period_seconds"]
        coverage = summarize_coverage(observations, expected_sensor_hours=expected_hours)
        rows.append({
            **sensor,
            "active_from": timestamp(sensor["active_from"]) if sensor["active_from"] is not None else None,
            "active_to": timestamp(sensor["active_to"]) if sensor["active_to"] is not None else None,
            "reporting_period_seconds": dict(sorted(periods[key].items())),
            "missing_intervals": _missing_intervals(expected_hours, observations),
            **coverage,
        })
        if cadence == SUPPORTED_CADENCE_SECONDS:
            hourly_observations.extend(observations)
            hourly_expected.extend(expected_hours)
        active_start = sensor["active_from"] or start
        active_end = sensor["active_to"] or end
        station_hours[sensor["station_id"]].update(
            row["period_start"] for row in observations if row["usable"]
            and active_start <= row["period_start"] and row["period_start"] + HOUR <= active_end
        )

    return PM25Coverage({
        "current_observations": len(current),
        "observations_outside_window": outside_window,
        "hourly_cadence_sensors": sum(row["expected_period_seconds"] == SUPPORTED_CADENCE_SECONDS for row in rows),
        "observed_sensor_hours": sum(row["observed_sensor_hours"] for row in rows),
        "usable_sensor_hours": sum(row["usable_sensor_hours"] for row in rows),
        "known_hourly_cadence": summarize_coverage(hourly_observations, expected_sensor_hours=hourly_expected),
        "sensors": rows,
    }, dict(station_hours))
