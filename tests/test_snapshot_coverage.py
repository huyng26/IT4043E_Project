"""Synthetic revision, cadence and availability checks for the snapshot report."""

from datetime import UTC, datetime, timedelta
import unittest

from collectors.snapshot_coverage import pm25_coverage, weather_coverage
from models import MeasurementEvent, timestamp


START = datetime(2026, 1, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)
STATION = "openaq:7"


def sensor(sensor_id="42", cadence=3600, active_from=None, active_to=None):
    return {"station_id": STATION, "sensor_id": sensor_id, "expected_period_seconds": cadence,
            "active_from": active_from, "active_to": active_to}


def measurement(hour, *, value=12, sensor_id="42", minutes=60, collected_hour=30):
    start = START + hour * HOUR
    collected = timestamp(START + collected_hour * HOUR)
    event = MeasurementEvent.from_dict({
        "schema_version": 1, "source": "openaq", "station_id": STATION, "sensor_id": sensor_id,
        "pollutant": "pm25", "value": value, "unit": "ug/m3", "source_flags": [],
        "period_start": timestamp(start), "period_end": timestamp(start + timedelta(minutes=minutes)),
        "collected_at": collected, "ingested_at": collected, "provider_payload": {"value": value},
    })
    return {**event.as_dict(), "event_id": event.event_id, "revision_hash": event.revision_hash}


class PM25CoverageTests(unittest.TestCase):
    def assess(self, envelopes, *sensors):
        return pm25_coverage(envelopes, {"schema_version": 1, "sensors": list(sensors)},
                            start=START, end=START + 5 * HOUR)

    def test_current_null_revision_and_activity_bounds_determine_gaps(self):
        old = measurement(1)
        result = self.assess([measurement(0), old, old, measurement(1, value=None, collected_hour=31),
                              measurement(3, value=0), measurement(5)],
                             sensor(active_from="2026-01-01T00:30:00Z", active_to="2026-01-01T04:30:00Z"))
        row = result.report["sensors"][0]
        self.assertEqual(result.report["current_observations"], 4)
        self.assertEqual(result.report["observations_outside_window"], 1)
        self.assertEqual((row["expected_sensor_hours"], row["usable_expected_sensor_hours"]), (3, 1))
        self.assertEqual((row["unusable_sensor_hours"], row["missing_sensor_hours"], row["unexpected_sensor_hours"]),
                         (1, 1, 1))
        self.assertEqual(row["missing_intervals"], [{"start": "2026-01-01T02:00:00Z", "end": "2026-01-01T03:00:00Z"}])
        self.assertEqual(result.usable_station_hours[STATION], {START + 3 * HOUR})

    def test_silent_known_sensor_and_unknown_cadence_are_distinct(self):
        result = self.assess([measurement(1, sensor_id="43"), measurement(2, sensor_id="44", minutes=30)],
                             sensor(), sensor("43", None), sensor("44", 1800))
        silent, unknown, subhour = result.report["sensors"]
        self.assertEqual((silent["expected_sensor_hours"], silent["completeness"]), (5, 0))
        self.assertEqual(silent["missing_intervals"], [{"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T05:00:00Z"}])
        self.assertEqual(unknown["observed_sensor_hours"], 1)
        self.assertIsNone(unknown["completeness"])
        self.assertEqual(subhour["reporting_period_seconds"], {"1800.0": 1})
        self.assertEqual(subhour["observed_sensor_hours"], 0)
        self.assertIsNone(subhour["expected_sensor_hours"])
        self.assertEqual(result.report["known_hourly_cadence"]["usable_sensor_hours"], 0)


def vintage(valid_hour, fetched_hour, value, *, location="grid:hanoi"):
    return {"location_id": location, "model": "gfs_seamless", "issue_time": None,
            "valid_time": timestamp(START + valid_hour * HOUR),
            "available_at": timestamp(START + fetched_hour * HOUR),
            "collected_at": timestamp(START + fetched_hour * HOUR),
            "revision_hash": f"revision-{value}", "vintage_id": f"vintage-{valid_hour}-{fetched_hour}-{value}",
            "values": {"temperature_2m": value, "precipitation": None}}


class WeatherCoverageTests(unittest.TestCase):
    def test_late_vintages_never_fill_earlier_pm25_hours(self):
        early = vintage(0, -1, 7)
        rows = [early, early, vintage(0, 1, None), vintage(0, 2, 99),
                vintage(1, 3, 25), vintage(2, 2, 0), vintage(5, 4, 10)]
        mappings = {"mappings": [
            {"station_id": STATION, "location_id": "grid:hanoi", "model": "gfs_seamless"},
            {"station_id": "openaq:8", "location_id": "grid:silent", "model": "gfs_seamless"},
        ]}
        pm25 = {STATION: {START + hour * HOUR for hour in range(4)}}
        actual, silent = weather_coverage(rows, mappings, start=START, end=START + 5 * HOUR,
                                         usable_pm25_hours=pm25)
        self.assertEqual(actual["observed_weather_hours"], 3)
        self.assertEqual(actual["hours_with_retrospective_weather"], 2)
        self.assertEqual(actual["weather_available_as_of_hour_end"], 2)
        self.assertEqual(actual["weather_fetched_only_after_hour_end"], 1)
        self.assertEqual(actual["nonnull_hours_by_variable_as_of_hour_end"], {
            "precipitation": 0, "temperature_2m": 1,
        })
        self.assertEqual(actual["pm25_hours_with_weather_as_of_hour_end"], 2)
        self.assertEqual(actual["pm25_hours_with_nonnull_weather_as_of_hour_end"], 1)
        self.assertEqual(silent["observed_weather_hours"], 0)
        self.assertEqual(silent["usable_pm25_station_hours"], 0)
