"""Offline coverage diagnostics for verified multisource snapshots."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta

from models import timestamp, utc_time
from streaming.measurements import current_measurements, parse_measurement
from streaming.quality.coverage import (
    SUPPORTED_CADENCE_SECONDS,
    expected_sensor_hours,
    parse_catalog,
    summarize_coverage,
)

HOUR = timedelta(hours=1)
REPORT_SCHEMA_VERSION = 1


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


def weather_coverage(envelopes, mappings, *, start, end, usable_pm25_hours):
    """Check which mapped weather hours were available by the end of that hour."""
    observed = defaultdict(set)
    retrospective = defaultdict(set)
    variables = defaultdict(set)
    available = defaultdict(dict)
    for row in envelopes:
        hour = utc_time(row["valid_time"], "valid_time")
        if not start <= hour < hour + HOUR <= end:
            continue
        key = row["location_id"], row["model"]
        observed[key].add(hour)
        variables[key].update(row["values"])
        available_at = utc_time(row["available_at"], "available_at")
        if available_at > hour:
            retrospective[key].add(hour)
        if available_at <= hour + HOUR:
            order = (available_at, utc_time(row["collected_at"], "collected_at"),
                     row["revision_hash"], row["vintage_id"])
            old = available[key].get(hour)
            if old is None or order > old[0]:
                available[key][hour] = (order, row["values"])

    report = []
    for mapping in mappings["mappings"]:
        key = mapping["location_id"], mapping["model"]
        weather = available[key]
        nonnull_by_variable = dict.fromkeys(sorted(variables[key]), 0)
        nonnull_hours = set()
        for hour, (_, values) in weather.items():
            for variable, value in values.items():
                if value is not None:
                    nonnull_by_variable[variable] += 1
                    nonnull_hours.add(hour)
        pm25 = usable_pm25_hours.get(mapping["station_id"], set())
        report.append({
            **mapping,
            "observed_weather_hours": len(observed[key]),
            "hours_with_retrospective_weather": len(retrospective[key]),
            "weather_available_as_of_hour_end": len(weather),
            "weather_fetched_only_after_hour_end": len(observed[key] - weather.keys()),
            "nonnull_weather_hours_as_of_hour_end": len(nonnull_hours),
            "nonnull_hours_by_variable_as_of_hour_end": nonnull_by_variable,
            "usable_pm25_station_hours": len(pm25),
            "pm25_hours_with_weather_as_of_hour_end": len(pm25 & weather.keys()),
            "pm25_hours_with_nonnull_weather_as_of_hour_end": len(pm25 & nonnull_hours),
        })
    return report


def snapshot_coverage(snapshot):
    """Build a deterministic JSON report from one verified snapshot."""
    metadata = snapshot.manifest["metadata"]
    start = utc_time(metadata["window_start"], "window_start")
    end = utc_time(metadata["window_end"], "window_end")
    pm25 = pm25_coverage((row for _, row in snapshot.envelopes(topic="air_quality_raw")),
                         snapshot.catalog, start=start, end=end)
    weather = weather_coverage((row for _, row in snapshot.envelopes(topic="weather_raw")),
                               snapshot.mappings, start=start, end=end,
                               usable_pm25_hours=pm25.usable_station_hours)
    histories = []
    for station, hours in sorted(pm25.usable_station_hours.items()):
        first = min(hours) if hours else None
        last = max(hours) if hours else None
        histories.append({
            "station_id": station,
            "usable_pm25_hours": len(hours),
            "first_usable_pm25_hour": timestamp(first) if first is not None else None,
            "last_usable_pm25_hour": timestamp(last) if last is not None else None,
            "span_hours": (last - first) // HOUR + 1 if first is not None else 0,
        })
    return {
        "schema_version": REPORT_SCHEMA_VERSION,
        "snapshot_id": snapshot.manifest["snapshot_id"],
        "window_start": timestamp(start),
        "window_end": timestamp(end),
        "selection_criteria": metadata["selection_criteria"],
        "availability_limitations": metadata["availability_limitations"],
        "pm25": pm25.report,
        "weather": weather,
        "station_histories": histories,
    }
