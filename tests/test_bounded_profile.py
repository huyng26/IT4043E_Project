"""The bounded collector profile can be validated offline."""

from datetime import UTC, datetime
import json
from pathlib import Path
import tempfile
import unittest

from collectors.bounded_profile import StationSelection, load_bounded_profile


EXAMPLE = Path(__file__).resolve().parents[1] / "config" / "collectors-bounded.example.json"
NOW = datetime(2026, 1, 3, tzinfo=UTC)


class BoundedProfileTests(unittest.TestCase):
    def test_example_selects_only_qualified_ids_and_normalizes_the_window(self):
        output = load_bounded_profile(EXAMPLE, history_days=30, current=NOW)
        self.assertEqual(output.stations, (StationSelection(7, (42,)),))
        self.assertEqual((output.start, output.end), (datetime(2026, 1, 1, tzinfo=UTC),
                                                       datetime(2026, 1, 2, tzinfo=UTC)))

    def test_rejects_ambiguous_or_unbounded_selection(self):
        example = json.loads(EXAMPLE.read_text())
        station = example["stations"][0]
        cases = (
            ({"stations": []}, "nonempty stations"),
            ({"stations": [station, station]}, "duplicate station_id"),
            ({"stations": [station, {**station, "station_id": "openaq:8"}]}, "duplicate sensor_id"),
            ({"stations": [{**station, "station_id": "7"}]}, "source-qualified"),
            ({"stations": [{**station, "sensor_ids": []}]}, "nonempty sensor_ids"),
            ({"start": "2025-12-30T00:00:00Z"}, "configured 2 days"),
            ({"start": "2026-01-01T00:30:00Z"}, "hour boundaries"),
            ({"end": "2026-01-04T00:00:00Z"}, "current UTC time"),
            ({"end": "2026-01-02T00:00:00"}, "timezone"),
            ({"scope": "global"}, "requires exactly"),
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "profile.json"
            for changes, error in cases:
                with self.subTest(changes=changes):
                    path.write_text(json.dumps({**example, **changes}))
                    with self.assertRaisesRegex(ValueError, error):
                        load_bounded_profile(path, history_days=2, current=NOW)
