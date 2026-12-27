"""Hourly PM2.5 kept from the global latest-value scan."""

import unittest
from datetime import UTC, datetime, timedelta

from fake_mongo import FakeDatabase

from database.scans import fill_history, fill_latest, scanned_hour

T0 = datetime(2026, 12, 22, tzinfo=UTC)
HOUR = timedelta(hours=1)


def scan(hour, value=5.0, sensor="openaq:1", **more):
    return scanned_hour(**{
        "station_id": "openaq:s", "sensor_id": sensor, "parameter": "pm25", "unit": "µg/m³",
        "value": value, "observed_at": T0 + (hour + 1) * HOUR, "collected_at": T0 + (hour + 2) * HOUR,
        **more})


def row(hour, value=50.0, usable=True):
    return {"key": f"k{hour}", "station_id": "openaq:s", "hour_start": T0 + hour * HOUR,
            "value_ug_m3": value, "usable": usable, "status": "ready", "execution": "batch"}


def database(*documents):
    fake = FakeDatabase()
    for document in documents:
        fake.scanned_hours.insert_one(document)
    return fake


def result(*rows, next_after=None, status=None):
    return {"status": status or ("ready" if rows else "empty"), "generation_id": "g",
            "cutoff_id": "c", "rows": list(rows), "next_after": next_after}


def fill(fake, page, *, limit=100, after=None, hours=24):
    return fill_history(fake, page, station_id="openaq:s", start=T0, end=T0 + hours * HOUR,
                        limit=limit, after=after)


class ScannedHourTests(unittest.TestCase):
    def test_a_whole_hour_value_is_the_hour_that_ends_there(self):
        self.assertEqual(scan(3)["hour_start"], T0 + 3 * HOUR)
        self.assertEqual(scan(3)["_id"], "openaq:1|2026-12-22T03")

    def test_anything_that_is_not_a_valid_hourly_pm25_value_is_dropped(self):
        for change in ({"observed_at": T0 + timedelta(minutes=30)}, {"unit": "ppm"}, {"unit": None},
                       {"parameter": "pm10"}, {"value": -1.0}, {"value": 5001}, {"value": None},
                       {"value": True}, {"value": float("nan")}):
            with self.subTest(change=change):
                self.assertIsNone(scan(3, **change))


class FillTests(unittest.TestCase):
    def test_scans_fill_only_hours_without_a_row(self):
        fake = database(scan(0), scan(1), scan(2), scan(2, 9.0, sensor="openaq:2"), scan(30))
        filled = fill(fake, result(row(0), row(1, None, usable=False)))
        self.assertEqual([(r["hour_start"], r["value_ug_m3"]) for r in filled["rows"]],
                         [(T0, 50.0), (T0 + HOUR, None), (T0 + 2 * HOUR, 7.0)])
        self.assertEqual(filled["rows"][2]["execution"], "scan")
        self.assertEqual(filled["rows"][2]["observation_count"], 2)

    def test_an_empty_series_becomes_ready(self):
        self.assertEqual(fill(database(scan(0)), result())["status"], "ready")
        self.assertEqual(fill(database(), result())["status"], "empty")
        self.assertEqual(fill(database(scan(0)), result(status="stale"))["rows"], [])

    def test_pages_cover_every_hour_once(self):
        stored = [row(h) for h in (0, 3, 4, 8, 9)]
        fake = database(*[scan(h) for h in range(12)])

        def resolver(limit, after):
            first = T0 if after is None else datetime.fromisoformat(after.split("~")[1]) + HOUR
            rest = [r for r in stored if r["hour_start"] >= first]
            page = rest[:limit]
            more = f"g~{page[-1]['hour_start'].isoformat()}~" if len(rest) > limit else None
            return result(*page, next_after=more)

        for limit in (1, 2, 3, 5, 100):
            with self.subTest(limit=limit):
                seen, after = [], None
                while True:
                    page = fill(fake, resolver(limit, after), limit=limit, after=after)
                    self.assertLessEqual(len(page["rows"]), limit)
                    seen += page["rows"]
                    after = page["next_after"]
                    if after is None:
                        break
                self.assertEqual([r["hour_start"] for r in seen], [T0 + h * HOUR for h in range(12)])
                self.assertEqual(sum(r["value_ug_m3"] == 50.0 for r in seen), len(stored))

    def test_latest_uses_a_scan_only_when_it_is_newer(self):
        page = {"status": "ready", "latest_observation": row(5), "latest_usable": row(4)}
        newer = fill_latest(database(scan(6), scan(2)), page, station_id="openaq:s")
        self.assertEqual(newer["latest_usable"]["hour_start"], T0 + 6 * HOUR)
        self.assertEqual(newer["latest_observation"]["execution"], "scan")
        self.assertEqual(fill_latest(database(scan(3)), page, station_id="openaq:s"), page)
        none = {"status": "empty", "latest_observation": None, "latest_usable": None}
        self.assertEqual(fill_latest(database(scan(6)), none, station_id="openaq:s")["status"], "ready")


if __name__ == "__main__":
    unittest.main()
