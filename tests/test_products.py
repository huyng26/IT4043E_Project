"""Reference product semantics and the frozen batch input. Standard library only."""

import copy
import json
import random
import unittest
from datetime import timedelta

from batch_support import (
    BROKER_TIME, catalog, cutoff_document, cutoff_ranges, hour, live, mappings, pm25, record,
    rich_live, weather, wrapped,
)

from streaming.batch_input import BatchContext, InputError, input_manifest, validate_cutoff
from streaming.products import (
    build_products, decide_record, order_text, resolve_records, weather_product,
)
from streaming.quality.coverage import parse_catalog


def build(records, *, cutoff=None, rule="rules-v2", run_id="live", dataset="live", **options):
    return build_products(records, cutoff or cutoff_ranges(records), dataset=dataset,
                          run_id=run_id, rule_version=rule, **options)


def hours(products, station="openaq:1"):
    return {p["hour_start"]: p for p in products["pm25"] if p["station_id"] == station}


def at(products, n, station="openaq:1"):
    return hours(products, station)[order_text(hour(n))]


class HourlyTests(unittest.TestCase):
    def test_mean_of_usable_sensors(self):
        row = at(build(live([pm25(1, "a", 0, 10.0), pm25(1, "b", 0, 30.0)])), 0)
        self.assertEqual((row["value_ug_m3"], row["usable"], row["observation_count"]), (20.0, True, 2))
        self.assertEqual((row["coverage"], row["coverage_reason"]), (None, "catalog_not_provided"))

    def test_null_correction_retracts_the_hour(self):
        row = at(build(live([pm25(1, "a", 0, 40.0), pm25(1, "a", 0, None, collected=5)])), 0)
        self.assertEqual((row["value_ug_m3"], row["usable"], row["reason"]),
                         (None, False, "missing_value"))

    def test_revision_wins_by_collection_not_arrival(self):
        row = at(build(live([pm25(1, "a", 0, None, collected=5), pm25(1, "a", 0, 40.0)])), 0)
        self.assertIsNone(row["value_ug_m3"])

    def test_zero_is_a_value(self):
        row = at(build(live([pm25(1, "a", 0, 0)])), 0)
        self.assertEqual((row["value_ug_m3"], row["usable"]), (0.0, True))

    def test_quarantine_never_retracts(self):
        products = build(live([pm25(1, "a", 0, 40.0), b"{broken"]))
        self.assertEqual(at(products, 0)["value_ug_m3"], 40.0)

    def test_other_pollutant_and_period_make_no_hour(self):
        other = json.loads(pm25(1, "a", 0, 4.0))
        period = dict(other)
        for envelope in (other, period):
            del envelope["event_id"], envelope["revision_hash"]
        other["pollutant"] = "no2"
        period["period_end"] = "2026-01-01T02:00:00Z"
        products = build(live([json.dumps(e).encode() for e in (other, period)]))
        self.assertEqual(products["pm25"], [])
        self.assertEqual(sum(s["accepted"] for s in products["summaries"]), 2)

    def test_rules_v1_and_v2_agree_on_pm25_and_v1_makes_no_weather(self):
        records = rich_live()
        one, two = build(records, rule="rules-v1"), build(records)
        self.assertEqual(one["pm25"], two["pm25"])
        self.assertEqual(one["weather"], [])
        self.assertEqual(one["transport"]["not_processed:domain_not_in_rules"], 16)


class CoverageTests(unittest.TestCase):
    def row(self, document, records=None):
        records = records or live([pm25(1, "a", 0, 10.0), pm25(1, "b", 0, None)])
        row = at(build(records, catalog=parse_catalog(document)), 0)
        return row["coverage"], row["coverage_reason"]

    def test_known_denominator(self):
        self.assertEqual(self.row(catalog()), (0.5, None))

    def test_unknowns_are_null_with_a_reason(self):
        self.assertEqual(self.row(catalog(stations=(9,))), (None, "station_not_in_catalog"))
        self.assertEqual(self.row(catalog(cadence=None)), (None, "cadence_unknown"))
        self.assertEqual(self.row(catalog(active_from="2030-01-01T00:00:00Z")),
                         (None, "no_expected_sensor"))

    def test_unlisted_sensor_cannot_raise_coverage(self):
        self.assertEqual(self.row(catalog(sensors=("z",))), (0.0, None))


class WeatherTests(unittest.TestCase):
    def test_all_vintages_are_kept_newest_first(self):
        products = build(live(wx=[
            weather(1, 0, {"temperature_2m": t}, available=a, units={"temperature_2m": "°C"})
            for t, a in ((2, 60), (1, 0), (3, 30), (1, 0))]))
        (row,) = products["weather"]
        self.assertEqual([v["variables"][0]["value"] for v in row["vintages"]], [2.0, 3.0, 1.0])

    def test_one_bad_variable_leaves_the_others_usable(self):
        (row,) = build(live(wx=[weather(1, 0, {"temperature_2m": 20, "relative_humidity_2m": 150},
                       units={"temperature_2m": "°C", "relative_humidity_2m": "%"})]))["weather"]
        usable = {v["name"]: v["usable"] for v in row["vintages"][0]["variables"]}
        self.assertEqual(usable, {"temperature_2m": True, "relative_humidity_2m": False})

    def test_no_vintage_is_an_error(self):
        with self.assertRaises(ValueError):
            weather_product([])


class RecordTests(unittest.TestCase):
    def test_order_and_duplicates_do_not_matter(self):
        records = rich_live()
        expected = build(records)
        for seed in range(5):
            shuffled = records + random.Random(seed).sample(records, 20)
            random.Random(seed).shuffle(shuffled)
            self.assertEqual(build(shuffled), expected)

    def test_records_past_the_cutoff_are_ignored(self):
        records = live([pm25(1, "a", 0, 40.0), pm25(1, "a", 0, None, collected=5)])
        early = build(records, cutoff=cutoff_ranges(records[:1]))
        self.assertEqual(at(early, 0)["value_ug_m3"], 40.0)
        self.assertEqual(early["transport"], {"records": 1, "decision": 1})

    def test_same_content_published_twice_adds_a_delivery_not_a_fact(self):
        one = build(live([pm25(1, "a", 0, 40.0)]))
        two = build(live([pm25(1, "a", 0, 40.0)] * 2))
        self.assertEqual(one["pm25"], two["pm25"])
        self.assertEqual([s["deliveries"] for s in two["summaries"]], [2])

    def test_experiment_wrappers(self):
        items = [("d1", "air_quality_raw", pm25(1, "a", 0, 40.0)), ("d2", "weather_raw", weather(1, 0)),
                 ("d1", "air_quality_raw", pm25(1, "a", 0, 40.0)),           # republished
                 ("d1", "air_quality_raw", pm25(1, "a", 0, 1.0, collected=9)),  # conflict
                 ("x", "air_quality_raw", pm25(1, "a", 0, 2.0, collected=9))]
        records = wrapped("run", items, foreign=("x",))
        records.append(record("quality_replay_noisy", 5, b"not json", dataset="experiment", run_id="run"))
        products = build(records, dataset="experiment", run_id="run")
        self.assertEqual(at(products, 0)["value_ug_m3"], 40.0)
        self.assertEqual(products["transport"], {
            "decision": 2, "other_run": 1, "records": 6, "redelivered": 1,
            "rejected:conflicting_redelivery": 1, "rejected:invalid_wrapper": 1})
        self.assertEqual(sum(s["deliveries"] for s in products["summaries"]), 2)

    def test_wrapper_v1(self):
        records = wrapped("run", [("d", "air_quality_raw", pm25(1, "a", 0, 4.0))], version=1)
        for rule in ("rules-v1", "rules-v2"):
            products = build(records, dataset="experiment", run_id="run", rule=rule)
            self.assertEqual(at(products, 0)["value_ug_m3"], 4.0)

    def test_wrapper_v2_mode_must_match_its_topic(self):
        (r,) = wrapped("run", [("d", "air_quality_raw", pm25(1, "a", 0, 4.0))], mode="normal")
        result = decide_record("quality_replay_noisy", r["value"], dataset="experiment",
                               run_id="run", rule_version="rules-v2")
        self.assertEqual((result["outcome"], result["reason"]), ("rejected", "invalid_wrapper"))

    def test_live_job_never_unwraps_experiment_topics(self):
        (r,) = wrapped("run", [("d", "air_quality_raw", pm25(1, "a", 0, 4.0))])
        result = decide_record(r["topic"], r["value"], dataset="live", run_id="live",
                               rule_version="rules-v2")
        self.assertEqual(result["outcome"], "not_processed")

    def test_poison_record_does_not_stop_the_build(self):
        bad = pm25(1, "a", 0, 4.0).replace(b"2026-01-01T00:00:00Z", b"0001-01-01T00:00:00+14:00")
        decided, transport = resolve_records(
            live([bad]), cutoff_ranges(live([bad])), dataset="live", run_id="live",
            rule_version="rules-v2")
        self.assertEqual(transport["records"], 1)
        self.assertEqual(len(decided) + transport["rejected:rule_error"], 1)

    def test_unencodable_text_is_made_storable(self):
        raw = weather(1, 0).replace(b'"grid:1"', b'"grid:\\ud800"')
        decided, _ = resolve_records(live(wx=[raw]), cutoff_ranges(live(wx=[raw])), dataset="live",
                                     run_id="live", rule_version="rules-v2")
        repr(decided).encode("utf-8")


class EpochTests(unittest.TestCase):
    def test_a_recreated_topic_reuses_offsets_without_collisions(self):
        records = live([pm25(1, "a", 0, 40.0), pm25(1, "a", 1, 7.0)])
        again = [{**r, "topic_epoch": "epoch-2"}
                 for r in live([pm25(1, "a", 0, None, collected=5)])]
        cutoff = cutoff_ranges(records + again)
        self.assertEqual([(c["topic_epoch"], c["end_offset"]) for c in cutoff],
                         [("epoch-1", 1), ("epoch-2", 0)])
        products = build(records + again)
        self.assertEqual(products["transport"]["records"], 3)
        self.assertIsNone(at(products, 0)["value_ug_m3"])
        validate_cutoff(cutoff_document(records + again, [
            {"path": "raw/live/live/air_quality_raw/a.parquet", "sha256": "0" * 64,
             "record_count": 3, "topic": "air_quality_raw"}]))


class SummaryTests(unittest.TestCase):
    def test_counts_and_time_placement(self):
        summaries = build(rich_live())["summaries"]
        total = sum(s["deliveries"] for s in summaries)
        self.assertEqual(total, sum(s["accepted"] + s["quarantined"] for s in summaries))
        late = [s for s in summaries if s["quarantined"]]
        self.assertEqual({s["hour"] for s in late},
                         {order_text(BROKER_TIME.replace(minute=0))})

    def test_expected_sensor_hours_need_catalog_and_window(self):
        records = live([pm25(1, "a", 0, 10.0), pm25(1, "b", 0, None)])
        summaries = build(records, catalog=parse_catalog(catalog()), window=(hour(0), hour(2)))["summaries"]
        self.assertEqual(sum(s["expected_sensor_hours"] for s in summaries), 4)
        self.assertEqual(sum(s["usable_expected_sensor_hours"] for s in summaries), 1)


class InputTests(unittest.TestCase):
    def document(self, **changes):
        files = [{"path": "raw/live/live/air_quality_raw/date=2026-01-03/a.parquet",
                  "sha256": "0" * 64, "record_count": 1, "topic": "air_quality_raw"}]
        return {**cutoff_document(live([b"{}"]), files), **changes}

    def test_valid(self):
        validate_cutoff(self.document())

    def test_invalid(self):
        good = self.document()

        def file(**changes):
            return [{**good["files"][0], **changes}]

        def entry(**changes):
            return [{**good["cutoff"][0], **changes}]

        for changes in (
            {"schema_version": 2}, {"schema_version": True}, {"dataset": "other"},
            {"run_id": "x"}, {"run_id": "../x"}, {"dataset": "experiment"},
            {"manifest_sha256": "z"}, {"cutoff": []}, {"files": []},
            {"cutoff": entry(end_offset=-1)}, {"cutoff": entry(start_offset=5)},
            {"cutoff": good["cutoff"] * 2}, {"files": good["files"] * 2},
            {"files": file(path="/etc/passwd")},
            {"files": file(path="raw/live/live/air_quality_raw/../../x")},
            {"files": file(path="raw/live/live/air_quality_raw/*.parquet")},
            {"files": file(path="raw/experiment/r/air_quality_raw/x.parquet")},
            {"files": file(topic="weather_raw")}, {"files": file(sha256="")},
            {"files": file(record_count=-1)},
        ):
            with self.subTest(changes), self.assertRaises(InputError):
                validate_cutoff({**copy.deepcopy(good), **changes})
        with self.assertRaises(InputError):
            validate_cutoff({k: v for k, v in good.items() if k != "files"})

    def test_input_hash_follows_everything_that_changes_rows(self):
        base = input_manifest(self.document(), BatchContext(), rule_version="rules-v2")
        same = input_manifest(self.document(), BatchContext(), rule_version="rules-v2")
        self.assertEqual(base, same)
        others = [
            input_manifest(self.document(), BatchContext(), rule_version="rules-v1"),
            input_manifest(self.document(), BatchContext(catalog=catalog()), rule_version="rules-v2"),
            input_manifest(self.document(), BatchContext(mappings=mappings()), rule_version="rules-v2"),
            input_manifest(self.document(), BatchContext(window_start=hour(0), window_end=hour(1)),
                           rule_version="rules-v2"),
            input_manifest(self.document(manifest_id="m2"), BatchContext(), rule_version="rules-v2"),
        ]
        self.assertEqual(len({m["input_sha256"] for m in [base, *others]}), 6)
        with self.assertRaises(InputError):
            input_manifest(self.document(), BatchContext(), rule_version="rules-v9")

    def test_window_must_be_whole_hours(self):
        for start, end in ((hour(0), None), (hour(1), hour(0)),
                           (hour(0) + timedelta(minutes=1), hour(2))):
            with self.assertRaises(InputError):
                BatchContext(window_start=start, window_end=end)


if __name__ == "__main__":
    unittest.main()
