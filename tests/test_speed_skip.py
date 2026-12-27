"""Skipping a backlog behind a batch cutoff must not change any later speed product."""

import unittest
from types import SimpleNamespace
from unittest import mock

from batch_support import EPOCH, cutoff_ranges, hour, live, pm25, rich_live
from speed_support import RULE, assert_close, factory, live_config, reference, source

try:
    import pymongo  # noqa: F401
except ImportError:
    pymongo = None

if pymongo is not None:
    from fake_mongo import test_database

    from database import products as store
    from database import serving, speed
    from streaming import speed_skip
    from streaming.speed_core import run_batch


@unittest.skipIf(pymongo is None, "pymongo is not installed")
class SkipTests(unittest.TestCase):
    def setUp(self):
        self.db, cleanup = test_database()
        self.addCleanup(cleanup)
        store.initialize_products(self.db, "live")
        speed.initialize_speed(self.db, "live")
        self.config = live_config()

    def run_batch(self, records, batch_id=0):
        return run_batch(source(records), self.config, factory(self.db), batch_id)

    def skip(self, records, size=1000):
        """What ``main`` does after the coverage check, on the records of a cutoff."""
        ranges = speed_skip.skipped_ranges(self.db, self.config, cutoff_ranges(records))
        starts = {(r["topic"], r["partition"]): r["start_offset"] for r in ranges}
        rows = [r for r in records
                if r["offset"] >= starts.get((r["topic"], r["partition"]), 10**9)]
        with mock.patch.object(speed_skip, "CHUNK", size):
            counts = list(speed_skip.seed_partition(rows, self.config, factory(self.db)))
        return rows, counts[0], speed_skip.finish(self.db, self.config, ranges)

    def current(self):
        """Speed products computed at their key's current version."""
        return {d["key"]: d["speed"][RULE]["product"] for d in self.db.key_dependencies.find({})
                if d.get("speed", {}).get(RULE, {}).get("input_version") == d["input_version"]}

    def test_products_after_a_skip_equal_a_full_run(self):
        records = rich_live()
        last = max(r["offset"] for r in records)
        compared = 0
        for low, high in ((0, last // 2), (last // 4, last // 2), (last // 3, last - 2)):
            with self.subTest(low=low, high=high):
                self.setUp()
                self.run_batch([r for r in records if r["offset"] < low])
                self.skip([r for r in records if r["offset"] <= high], size=3)
                self.run_batch([r for r in records if r["offset"] > high], 1)
                expected, actual = reference(records), self.current()
                touched = {k for k, d in ((d["key"], d) for d in self.db.key_dependencies.find({}))
                           if any(o > high for o in d.get("offsets", {}).values())}
                self.assertTrue(touched)
                self.assertLessEqual(touched, set(actual))
                for key in touched:
                    assert_close(self, actual[key], expected[key], key)
                    compared += 1
        self.assertGreater(compared, 5)

    def test_later_hours_that_were_only_skipped_are_still_recomputed(self):
        flat = [pm25(1, "a", n, 10.0) for n in range(4)]
        records = live([pm25(1, "a", 0, 50.0), *flat[1:], pm25(1, "a", 0, 10.0, collected=9)])
        self.skip(records[:4])
        self.assertEqual(self.current(), {})  # nothing computed: the batch serves these
        self.run_batch(records[4:])  # the correction completes a flatline at hour 3
        actual, expected = self.current(), reference(records)
        self.assertEqual(len(actual), 4)
        assert_close(self, actual, expected)

    def test_interrupted_batch_is_settled_and_a_repeat_is_harmless(self):
        records = live([pm25(1, "a", n, 10.0 + n) for n in range(3)])
        change = {"scope": "live", "run_id": "live", "topic": "air_quality_raw",
                  "topic_epoch": EPOCH, "partition": 0}
        old = serving.register_change(self.db, ref=serving.pm25_ref("openaq:1", hour(0)),
                                      offset=records[0]["offset"], **change)
        newer = serving.register_change(self.db, ref=serving.pm25_ref("openaq:1", hour(1)),
                                        offset=99, **change)
        rows, counts, cleared = self.skip(records)
        self.assertEqual((len(rows), counts["facts"], cleared), (3, 3, 1))
        pending = [d["pending"] for d in self.db.key_dependencies.find({}) if d["pending"]]
        self.assertEqual(pending, [[newer]])  # beyond the cutoff: not ours to clear
        self.assertNotIn([old], pending)
        list(speed_skip.seed_partition(rows, self.config, factory(self.db)))
        self.assertEqual(self.db.speed_facts.count_documents({}), 3)
        self.assertEqual(self.skip(records)[0], [])  # the frontier now covers them

    def test_refuses_without_a_covering_generation(self):
        cutoff = cutoff_ranges(live([pm25(1, "a", 0, 1.0), pm25(1, "a", 1, 1.0)]))
        with self.assertRaises(speed_skip.SkipError):
            speed_skip.check_batch_covers(self.db, self.config, cutoff)
        for end, covered in ((0, False), (1, True)):
            held = [{**c, "end_offset": end} for c in cutoff]
            context = SimpleNamespace(generation_id="g", rule=RULE, manifest={"cutoff": held})
            with mock.patch.object(serving, "_Context", return_value=context):
                if covered:
                    self.assertEqual(
                        speed_skip.check_batch_covers(self.db, self.config, cutoff), "g")
                else:
                    with self.assertRaises(speed_skip.SkipError):
                        speed_skip.check_batch_covers(self.db, self.config, cutoff)

    def test_starting_offsets_follow_the_cutoff(self):
        cutoff = [{"topic": "weather_raw", "topic_epoch": EPOCH, "partition": p,
                   "start_offset": 0, "end_offset": e} for p, e in ((0, 9), (1, 4))]
        self.assertEqual(speed_skip.starting_offsets(cutoff), {"weather_raw": {"0": 10, "1": 5}})


if __name__ == "__main__":
    unittest.main()
