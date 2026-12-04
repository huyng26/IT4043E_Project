"""P2 paired multisource quality: contracts, rules-v2, warnings, builder, evaluator."""

import ast
import base64
import contextlib
import copy
import io
import json
import shutil
import tempfile
import unittest
from pathlib import Path

from paired_support import (
    FETCH, config, context, export, payload, pm25_envelope, weather_envelope, weather_values,
)
from collectors.snapshot import export_snapshot, outbox_records
from streaming.quality.contracts import build_wrapper
from streaming.quality.contracts_v2 import (
    MODE_TOPICS, build_wrapper_v2, decode_wrapper_v2_payload, validate_decision_v2,
    validate_wrapper_v2,
)
from streaming.quality.paired_run import process_run
from streaming.quality.rules import evaluate_payload
from streaming.quality.rules_v2 import evaluate_payload_v2, select_current_v2
from streaming.quality.warnings import compute_warnings, validate_warning_config
from streaming.quality_paired import (
    GROUP_SCENARIOS, INJECTOR_V4_VERSION, INJECTOR_VERSION, ROW_FAULTS, WARNING_SCENARIOS,
    build_paired, main, validate_config,
)
from streaming.quality_paired_evaluation import evaluate_paired, evaluate_run_dir

SHA = "a" * 64
ROOT = Path(__file__).resolve().parents[1]


def wrapper(**changes):
    values = dict(
        comparison_id="pc-1", run_id="pc-1-noisy", mode="noisy", delivery_id="d1",
        original_topic="weather_raw", original_key=b"grid:1",
        source_record_ref={"snapshot_sha256": SHA, "record_number": 0},
        payload=b"\x00not json\xff", scheduled_release_index=0,
    )
    values.update(changes)
    return build_wrapper_v2(**values)


def weather(values=None, units=None, **changes):
    envelope = weather_envelope(1, 2, values or weather_values(1, 2), units)
    envelope.update(changes)
    return envelope


def decide_weather(envelope):
    return evaluate_payload_v2(payload(envelope), source_topic="weather_raw")


class WrapperV2Tests(unittest.TestCase):
    def test_round_trips_arbitrary_bytes_and_distinguishes_null_key(self):
        item = wrapper()
        self.assertEqual(decode_wrapper_v2_payload(item, topic="quality_replay_noisy", run_id="pc-1-noisy"),
                         b"\x00not json\xff")
        self.assertEqual(base64.b64decode(item["original_key_base64"]), b"grid:1")
        self.assertIsNone(wrapper(original_key=None)["original_key_base64"])

    def test_rejects_unknown_fields_and_label_smuggling(self):
        for field in ("fault", "expected", "original_value"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "unexpected"):
                validate_wrapper_v2({**wrapper(), field: "x"})

    def test_mode_must_match_exact_topic_and_run(self):
        item = wrapper()
        with self.assertRaisesRegex(ValueError, "contradicts"):
            validate_wrapper_v2(item, topic="quality_replay_normal")
        for topic in ("quality_replay_raw", "quality_replay_noisy_extra", "weather_raw"):
            with self.subTest(topic=topic), self.assertRaisesRegex(ValueError, "allowed"):
                validate_wrapper_v2(item, topic=topic)
        with self.assertRaisesRegex(ValueError, "different run"):
            validate_wrapper_v2(item, run_id="pc-1-normal")

    def test_rejects_bad_values(self):
        cases = {
            "mode": "live", "original_topic": "air_quality_latest", "schema_version": 1,
            "payload_sha256": SHA, "scheduled_release_index": -1, "original_key_base64": "%%",
        }
        for field, value in cases.items():
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_wrapper_v2({**wrapper(), field: value})

    def test_v1_and_v2_wrappers_do_not_cross(self):
        v1 = build_wrapper(run_id="r", delivery_id="d", original_topic="air_quality_raw", original_key=None,
                           source_record_ref={"snapshot_sha256": SHA, "record_number": 1},
                           payload=b"{}", scheduled_release_index=0)
        with self.assertRaises(ValueError):
            validate_wrapper_v2(v1)
        from streaming.quality.contracts import validate_wrapper
        with self.assertRaises(ValueError):
            validate_wrapper(wrapper())


class RulesV2PM25Tests(unittest.TestCase):
    def test_pm25_matches_rules_v1_semantics(self):
        cases = [pm25_envelope(1, "a", 0, value) for value in (0, 12.5, -3, None)]
        cases.append(pm25_envelope(1, "a", 0, 0.02, unit="mg/m3"))
        cases.append(pm25_envelope(1, "a", 0, 4, unit="ppb"))
        for envelope in cases:
            v1 = evaluate_payload(payload(envelope), source_topic="air_quality_raw", rule_version="rules-v1")
            v2 = evaluate_payload_v2(payload(envelope), source_topic="air_quality_raw")
            with self.subTest(value=envelope["value"], unit=envelope["unit"]):
                self.assertEqual(v2["rule_version"], "rules-v2")
                self.assertEqual(v2["domain"], "pm25")
                self.assertEqual(v2["quality_flags"], v1["quality_flags"])
                self.assertEqual(v2["usable"], v1["usable"])
                self.assertEqual(v2["pm25"]["value_ug_m3"], v1["value_ug_m3"])
                self.assertEqual(v2["identity"]["revision_hash"], v1["revision_hash"])

    def test_pm25_quarantine_has_no_identity(self):
        decision = evaluate_payload_v2(b'{"value": 1', source_topic="air_quality_raw")
        self.assertEqual((decision["disposition"], decision["reason"]), ("quarantined", "invalid_json"))
        self.assertIsNone(decision["identity"])

    def test_rejects_unknown_topic_and_rule_version(self):
        with self.assertRaises(ValueError):
            evaluate_payload_v2(b"{}", source_topic="air_quality_latest")
        with self.assertRaises(ValueError):
            evaluate_payload_v2(b"{}", source_topic="weather_raw", rule_version="rules-v1")


class RulesV2WeatherTests(unittest.TestCase):
    def test_baseline_vintage_keeps_source_hashes_and_null_is_not_zero(self):
        envelope = weather({**weather_values(1, 2), "precipitation": None, "wind_speed_10m": 0})
        decision = decide_weather(envelope)
        self.assertEqual(decision["disposition"], "accepted")
        for field in ("event_id", "revision_hash", "vintage_id"):
            self.assertEqual(decision["identity"][field], envelope[field])
        variables = decision["weather"]["variables"]
        self.assertEqual(variables["precipitation"]["quality_flags"], ["missing_value"])
        self.assertIsNone(variables["precipitation"]["canonical_value"])
        self.assertEqual(variables["wind_speed_10m"]["canonical_value"], 0)  # zero is valid
        self.assertTrue(variables["wind_speed_10m"]["usable"])
        self.assertTrue(decision["usable"])
        self.assertEqual(decision["quality_flags"], ["precipitation:missing_value"])

    def test_supported_conversions(self):
        cases = {
            ("temperature_2m", "°F", 68): 20,
            ("temperature_2m", "K", 293.15): 20,
            ("temperature_2m", "degC", -5): -5,
            ("relative_humidity_2m", "fraction", 0.65): 65,
            ("surface_pressure", "Pa", 101000): 1010,
            ("surface_pressure", "kPa", 101): 1010,
            ("wind_speed_10m", "km/h", 36): 10,
            ("wind_direction_10m", "deg", 90): 90,
            ("precipitation", "cm", 0.25): 2.5,
        }
        for (name, unit, value), canonical in cases.items():
            values, units = weather_values(1, 2), dict(weather()["units"])
            values[name], units[name] = value, unit
            variable = decide_weather(weather(values, units))["weather"]["variables"][name]
            with self.subTest(name=name, unit=unit):
                self.assertTrue(variable["usable"])
                self.assertAlmostEqual(variable["canonical_value"], canonical, delta=1e-9)
                self.assertTrue(variable["repair_actions"])

    def test_wind_direction_360_maps_to_zero(self):
        values = {**weather_values(1, 2), "wind_direction_10m": 360}
        variable = decide_weather(weather(values))["weather"]["variables"]["wind_direction_10m"]
        self.assertEqual(variable["canonical_value"], 0)
        self.assertEqual(variable["repair_actions"], ["wind_direction_360_normalized"])

    def test_bad_variable_does_not_hide_valid_ones(self):
        values = {**weather_values(1, 2), "relative_humidity_2m": 101, "wind_speed_10m": -1,
                  "precipitation": -0.1, "surface_pressure": 0}
        decision = decide_weather(weather(values))
        variables = decision["weather"]["variables"]
        for name in ("relative_humidity_2m", "wind_speed_10m", "precipitation", "surface_pressure"):
            self.assertEqual(variables[name]["quality_flags"], ["out_of_physical_range"], name)
            self.assertIsNone(variables[name]["canonical_value"])  # never clamped
        self.assertTrue(variables["temperature_2m"]["usable"])
        self.assertTrue(decision["usable"])

    def test_boundaries_are_valid(self):
        values = {**weather_values(1, 2), "relative_humidity_2m": 100, "temperature_2m": -273.15,
                  "precipitation": 0, "wind_direction_10m": 0}
        variables = decide_weather(weather(values))["weather"]["variables"]
        self.assertTrue(all(variables[n]["usable"] for n in values), variables)

    def test_unsupported_unit_and_variable_and_unparseable(self):
        values = {**weather_values(1, 2), "snow_depth": 3, "wind_speed_10m": True, "temperature_2m": "1,5"}
        units = {**weather()["units"], "snow_depth": "m", "surface_pressure": "mmHg"}
        variables = decide_weather(weather(values, units))["weather"]["variables"]
        self.assertEqual(variables["snow_depth"]["quality_flags"], ["unsupported_variable"])
        self.assertEqual(variables["surface_pressure"]["quality_flags"], ["unsupported_unit"])
        self.assertEqual(variables["surface_pressure"]["received_value"], 1006)  # raw value preserved
        self.assertEqual(variables["wind_speed_10m"]["quality_flags"], ["unparseable_value"])
        self.assertEqual(variables["temperature_2m"]["quality_flags"], ["unparseable_value"])

    def test_numeric_string_and_timezone_repairs_round_trip_hashes(self):
        envelope = weather()
        envelope["values"]["temperature_2m"] = f" {json.dumps(envelope['values']['temperature_2m'])} "
        for field in ("valid_time", "available_at", "collected_at", "ingested_at"):
            envelope[field] = envelope[field].replace("Z", "+00:00") if field != "valid_time" else "2026-01-01T09:00:00+07:00"
        decision = decide_weather(envelope)
        self.assertEqual(decision["disposition"], "accepted", decision["detail"])
        self.assertEqual(decision["identity"]["vintage_id"], weather()["vintage_id"])
        self.assertEqual(decision["repair_actions"], ["numeric_string_parsed", "timestamp_normalized_to_utc"])

    def test_structural_failures_quarantine(self):
        stale = weather()
        stale["values"]["temperature_2m"] += 1
        late = weather()
        late["collected_at"] = "2026-01-02T00:00:00Z"  # before available_at
        missing = weather()
        del missing["location_id"]
        naive = weather()
        naive["valid_time"] = "2026-01-01T02:00:00"
        off_hour = weather()
        off_hour["valid_time"] = "2026-01-01T02:30:00Z"
        cases = {
            "integrity_mismatch": payload(stale),
            "invalid_envelope": payload(late),
            "missing_required_field": payload(missing),
            "missing_timezone": payload(naive),
            "invalid_json": b'{"values": NaN}',
            "invalid_utf8": b"\xff",
            "not_an_object": b"[]",
        }
        cases["invalid_envelope_hour"] = payload(off_hour)
        for reason, raw in cases.items():
            decision = evaluate_payload_v2(raw, source_topic="weather_raw")
            with self.subTest(reason=reason):
                self.assertEqual(decision["disposition"], "quarantined")
                self.assertEqual(decision["reason"], reason.replace("_hour", ""))
                self.assertIsNone(decision["identity"])

    def test_decision_validation_rejects_inconsistency(self):
        decision = decide_weather(weather())
        broken = copy.deepcopy(decision)
        broken["weather"]["variables"]["temperature_2m"]["usable"] = False
        with self.assertRaises(ValueError):
            validate_decision_v2(broken)
        with self.assertRaises(ValueError):
            validate_decision_v2({**decision, "pm25": {}})


class SelectionTests(unittest.TestCase):
    def test_newest_weather_vintage_wins_even_if_unusable(self):
        old = decide_weather(weather())
        null = {name: None for name in weather_values(1, 2)}
        new = decide_weather(weather_envelope(1, 2, null, available_at="2026-01-03T01:00:00Z"))
        self.assertEqual(new["disposition"], "accepted", new["detail"])
        current = select_current_v2([new, old])
        self.assertEqual(current, [new])
        self.assertFalse(current[0]["usable"])
        self.assertEqual(select_current_v2([old, new], available_before="2026-01-03T00:30:00Z"), [old])

    def test_quarantine_never_retracts(self):
        old = decide_weather(weather())
        bad = evaluate_payload_v2(b"{", source_topic="weather_raw")
        self.assertEqual(select_current_v2([old, bad]), [old])

    def test_pm25_correction_to_null_wins(self):
        first = pm25_envelope(1, "a", 0, 10)
        later = pm25_envelope(1, "a", 0, None)
        later.update(collected_at="2026-01-03T01:00:00Z", ingested_at="2026-01-03T01:00:00Z")
        from models import MeasurementEvent
        later["revision_hash"] = MeasurementEvent.from_dict(later).revision_hash
        decisions = [evaluate_payload_v2(payload(e), source_topic="air_quality_raw") for e in (later, first)]
        current = select_current_v2(decisions)
        self.assertEqual(len(current), 1)
        self.assertFalse(current[0]["usable"])


class WarningTests(unittest.TestCase):
    def series(self, values, *, station=1, sensor="a"):
        return [evaluate_payload_v2(payload(pm25_envelope(station, sensor, h, v)), source_topic="air_quality_raw")
                for h, v in enumerate(values)]

    def statuses(self, decisions, config=None):
        return [e["status"] for e in compute_warnings(decisions, config)["entries"]]

    def test_insufficient_history_then_spike(self):
        decisions = self.series([10, 11, 10, 12, 80])
        self.assertEqual(self.statuses(decisions), ["insufficient_history"] * 3 + ["ok", "spike"])
        self.assertTrue(decisions[-1]["usable"])  # warnings never discard values
        self.assertEqual(decisions[-1]["warnings"], [])

    def test_flatline_and_precipitation_exemption(self):
        self.assertEqual(self.statuses(self.series([7, 7, 7, 7, 7]))[-2:], ["flatline", "flatline"])
        rain = [decide_weather(weather_envelope(1, h, {**weather_values(1, h), "precipitation": 0}))
                for h in range(6)]
        entries = compute_warnings(rain)["entries"]
        self.assertNotIn("flatline", {e["status"] for e in entries if e["variable"] == "precipitation"})
        self.assertIn("flatline", {e["status"] for e in entries if e["variable"] == "surface_pressure"})

    def test_only_previously_available_history_is_used(self):
        late = [decide_weather(weather_envelope(1, h, weather_values(1, h),
                                                available_at="2026-01-05T00:00:00Z")) for h in range(4)]
        current = decide_weather(weather_envelope(1, 5, weather_values(1, 5), available_at=FETCH))
        entries = [e for e in compute_warnings(late + [current])["entries"]
                   if e["event_id"] == current["identity"]["event_id"]]
        self.assertTrue(entries)
        self.assertEqual({e["status"] for e in entries}, {"insufficient_history"})

    def test_gaps_break_flatlines_and_config_is_validated(self):
        decisions = [d for i, d in enumerate(self.series([7] * 6)) if i != 3]
        self.assertNotIn("flatline", self.statuses(decisions, {"min_history": 2}))
        for bad in ({"window": 0}, {"min_history": 9}, {"spike_threshold": -1}, {"surprise": 1},
                    {"version": "warnings-v0"}, {"flatline_length": 1}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_warning_config(bad)


class PairedBuildTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._temp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._temp.name)
        cls.snapshot = cls.root / "snapshot"
        cls.snapshot_id = export(cls.snapshot)["snapshot_id"]

    @classmethod
    def tearDownClass(cls):
        cls._temp.cleanup()

    def run_pair(self, cfg, name):
        out = self.root / name
        summary = build_paired(self.snapshot, out, config=cfg, expected_snapshot_id=self.snapshot_id)
        results = {mode: process_run(out, mode=mode) for mode in MODE_TOPICS}
        manifest = json.loads((out / "evaluator" / "manifest.json").read_text())
        return out, summary, manifest, evaluate_paired(manifest, results["normal"], results["noisy"])

    def assert_checks(self, report):
        failed = {k: v for k, v in report["checks"].items() if v is False}
        self.assertEqual(failed, {}, report["examples"])

    def test_control_is_semantically_equivalent(self):
        out, _, manifest, report = self.run_pair(config("control"), "control")
        self.assertIs(report["checks"]["no_op_control_equivalent"], True)
        self.assert_checks(report)
        normal = (out / "normal" / "replay.jsonl").read_text().splitlines()
        noisy = (out / "noisy" / "replay.jsonl").read_text().splitlines()
        payloads = lambda lines: [json.loads(l)["payload_base64"] for l in lines]  # noqa: E731
        self.assertEqual(payloads(normal), payloads(noisy))
        self.assertEqual(report["faulted_deliveries"], 0)
        self.assertIsNone(report["repair_accuracy"]["value"])
        self.assertIsNotNone(report["repair_accuracy"]["reason"])

    def test_every_fault_in_both_domains_matches_expectations(self):
        for fault in ROW_FAULTS:
            with self.subTest(fault=fault):
                _, _, manifest, report = self.run_pair(
                    config("single-fault", [fault], selected_input_fraction=0.5), f"single-{fault}")
                self.assert_checks(report)
                domains = {row["domain"] for row in report["faults"]}
                self.assertEqual(domains, {"pm25", "weather"}, report["faults"])

    def test_mixed_presets_with_groups_pass_all_checks(self):
        for profile in ("mixed-5", "mixed-15", "mixed-30"):
            with self.subTest(profile=profile):
                _, summary, manifest, report = self.run_pair(
                    config(profile, ROW_FAULTS, ("missing_interval", "correction_to_null"), group_fraction=0.2),
                    f"{profile}")
                self.assert_checks(report)
                self.assertGreater(report["corrections"]["injected"], 0)
                self.assertGreater(report["omitted_groups"], 0)
                self.assertLess(report["coverage"]["pm25"]["retained"]["value"], 1)
                # Small presets may select no repairable record: null with a reason.
                self.assertIn(report["repair_accuracy"]["value"], (1.0, None))
                if profile == "mixed-30":
                    self.assertEqual(report["repair_accuracy"]["value"], 1.0)

    def test_build_is_deterministic_and_run_ids_differ(self):
        cfg = config("mixed-30", ROW_FAULTS, ("correction_to_null",))
        first, second = self.root / "det-a", self.root / "det-b"
        build_paired(self.snapshot, first, config=cfg)
        build_paired(self.snapshot, second, config=cfg)
        for name in ("normal/replay.jsonl", "noisy/replay.jsonl", "run.json", "evaluator/manifest.json"):
            self.assertEqual((first / name).read_bytes(), (second / name).read_bytes(), name)
        info = json.loads((first / "run.json").read_text())
        self.assertNotEqual(info["runs"]["normal"]["run_id"], info["runs"]["noisy"]["run_id"])
        other = self.root / "det-seed"
        build_paired(self.snapshot, other, config=config("mixed-30", ROW_FAULTS, seed=1))
        self.assertNotEqual((first / "noisy/replay.jsonl").read_bytes(), (other / "noisy/replay.jsonl").read_bytes())

    def test_processor_inputs_carry_no_labels_and_never_need_the_manifest(self):
        out, _, manifest, _ = self.run_pair(config("mixed-30", ROW_FAULTS), "labels")
        for mode in MODE_TOPICS:
            for line in (out / mode / "replay.jsonl").read_text().splitlines():
                self.assertNotIn("fault", json.loads(line))
        run_text = (out / "run.json").read_text()
        for word in ("fault", "expected", "mutation"):
            self.assertNotIn(word, run_text)
        hidden = self.root / "labels-no-evaluator"
        shutil.copytree(out, hidden)
        shutil.rmtree(hidden / "evaluator")
        self.assertEqual(process_run(hidden, mode="noisy")["decisions"],
                         process_run(out, mode="noisy")["decisions"])

    def test_processing_modules_do_not_import_the_builder_or_evaluator(self):
        for module in ("streaming/quality/paired_run.py", "streaming/quality/rules_v2.py",
                       "streaming/quality/warnings.py", "streaming/quality/contracts_v2.py"):
            tree = ast.parse((ROOT / module).read_text())
            imported = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
            imported |= {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
            self.assertFalse({"streaming.quality_paired", "streaming.quality_paired_evaluation",
                              "streaming.quality_evaluation"} & imported, module)

    def test_configuration_guards(self):
        with self.assertRaisesRegex(ValueError, "not enabled"):
            validate_config({**config("control"), "enabled": False})
        example = json.loads((ROOT / "config" / "quality-paired.example.json").read_text())
        self.assertIs(example["enabled"], False)
        validate_config({**example, "enabled": True})
        bad = [
            config("control", ["numeric_string"]),
            config("single-fault", ["numeric_string", "missing_value"]),
            config("mixed", ["numeric_string"]),
            config("mixed-5", ROW_FAULTS, selected_input_fraction=0.2),
            config("mixed-30", ["numeric_string", "flatline"]),
            config("mixed-30", ROW_FAULTS, domains=["pm10"]),
            {**config("control"), "rule_version": "rules-v1"},
        ]
        for cfg in bad:
            with self.subTest(cfg=cfg["experiment"]), self.assertRaises(ValueError):
                validate_config(cfg)
        with self.assertRaises(FileExistsError):
            build_paired(self.snapshot, self.snapshot, config=config("control"))
        with self.assertRaisesRegex(ValueError, "snapshot_id"):
            build_paired(self.snapshot, self.root / "pinned", config=config("control"),
                         expected_snapshot_id="b" * 64)

    def test_single_domain_run(self):
        _, _, manifest, report = self.run_pair(
            config("mixed-30", ROW_FAULTS, domains=["weather"]), "weather-only")
        self.assertEqual(manifest["snapshot"]["record_counts"]["air_quality_raw"], 48)
        self.assertEqual({d["domain"] for d in manifest["deliveries"]}, {"weather"})
        self.assert_checks(report)
        self.assertEqual(report["coverage"]["pm25"]["retained"]["value"], None)

    def test_conflicting_redelivery_is_rejected_and_retry_is_idempotent(self):
        out = self.root / "retry"
        build_paired(self.snapshot, out, config=config("control"))
        path = out / "noisy" / "replay.jsonl"
        lines = path.read_text().splitlines()
        path.write_text("\n".join(lines + [lines[0]]) + "\n")
        self.assertEqual(len(process_run(out, mode="noisy")["decisions"]), len(lines))
        changed = json.loads(lines[1])
        changed["delivery_id"] = json.loads(lines[0])["delivery_id"]
        path.write_text("\n".join(lines + [json.dumps(changed)]) + "\n")
        with self.assertRaisesRegex(ValueError, "different bytes"):
            process_run(out, mode="noisy")
        normal_line = (out / "normal" / "replay.jsonl").read_text().splitlines()[0]
        path.write_text(normal_line + "\n")
        with self.assertRaisesRegex(ValueError, "transport rejection"):
            process_run(out, mode="noisy")


class EvaluatorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._temp = tempfile.TemporaryDirectory()
        root = Path(cls._temp.name)
        export(root / "snapshot")
        cls.out = root / "run"
        build_paired(root / "snapshot", cls.out,
                     config=config("mixed-30", ROW_FAULTS, ("correction_to_null",), group_fraction=0.2))
        cls.manifest = json.loads((cls.out / "evaluator" / "manifest.json").read_text())
        cls.normal = process_run(cls.out, mode="normal")
        cls.noisy = process_run(cls.out, mode="noisy")

    @classmethod
    def tearDownClass(cls):
        cls._temp.cleanup()

    def mutate(self, predicate, change):
        noisy = copy.deepcopy(self.noisy)
        roles = {d["delivery_id"]: d for d in self.manifest["deliveries"]}
        for item in noisy["decisions"]:
            if predicate(roles[item["key"]], item["decision"]):
                change(item["decision"])
                return evaluate_paired(self.manifest, self.normal, noisy)
        self.fail("no delivery matched")

    def test_baseline_report_passes(self):
        report = evaluate_paired(self.manifest, self.normal, self.noisy)
        self.assertTrue(all(v is not False for v in report["checks"].values()), report)

    def test_detects_changed_control(self):
        def change(d):
            d["quality_flags"], d["usable"] = ["source_flagged"], False
        report = self.mutate(lambda m, d: m["role"] == "control" and d["domain"] == "pm25", change)
        self.assertFalse(report["checks"]["no_control_false_positives"])

    def test_detects_wrong_repair_value(self):
        def change(d):
            d["pm25"]["value_ug_m3"] += 0.001
        report = self.mutate(lambda m, d: m["fault"] == "supported_unit_variation" and d["domain"] == "pm25"
                             and m["role"] == "faulted", change)
        self.assertFalse(report["checks"]["faults_matched_expected"])
        self.assertLess(report["repair_accuracy"]["value"], 1)

    def test_detects_revived_correction(self):
        def change(d):
            d["quality_flags"], d["usable"] = [], True
            d["pm25"]["value_ug_m3"] = 1.0
        report = self.mutate(lambda m, d: m["role"] == "correction" and d["domain"] == "pm25", change)
        self.assertFalse(report["checks"]["corrections_not_revived"])

    def test_rejects_results_from_another_replay(self):
        other = {**self.noisy, "input": {**self.noisy["input"], "sha256": "0" * 64}}
        with self.assertRaisesRegex(ValueError, "do not belong"):
            evaluate_paired(self.manifest, self.normal, other)

    def test_cli_round_trip(self):
        out = Path(self._temp.name) / "cli"
        shutil.copytree(self.out, out)
        with contextlib.redirect_stdout(io.StringIO()):
            for mode in MODE_TOPICS:
                self.assertEqual(main(["process", "--run-dir", str(out), "--mode", mode]), 0)
            self.assertEqual(main(["evaluate", "--run-dir", str(out)]), 0)
        report = json.loads((out / "evaluator" / "evaluation.json").read_text())
        self.assertEqual(report, evaluate_run_dir(out))


class WarningInjectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._temp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._temp.name)
        cls.snapshot = cls.root / "snapshot"
        cls.snapshot_id = export(cls.snapshot, stations=3, hours=16)["snapshot_id"]

    @classmethod
    def tearDownClass(cls):
        cls._temp.cleanup()

    def v4_config(self, profile="single-fault", faults=("numeric_string",), scenarios=(),
                  *, warnings=None, selected_input_fraction=0.0, group_fraction=0.5, seed=4043,
                  **experiment):
        cfg = config(
            profile, faults, scenarios, seed=seed,
            injector_version=INJECTOR_V4_VERSION,
            group_fraction=group_fraction,
            **experiment,
        )
        if profile in ("control", "single-fault", "mixed"):
            cfg["experiment"]["selected_input_fraction"] = selected_input_fraction
        if warnings is not None:
            cfg["warnings"] = warnings
        return cfg

    def run_pair(self, snapshot, cfg, name):
        out = self.root / name
        summary = build_paired(snapshot, out, config=cfg)
        results = {mode: process_run(out, mode=mode) for mode in MODE_TOPICS}
        manifest = json.loads((out / "evaluator" / "manifest.json").read_text())
        return out, summary, manifest, results, evaluate_paired(manifest, results["normal"], results["noisy"])

    def export_custom(self, name, rows, stations=1):
        snap = self.root / name
        catalog, mappings, metadata = context(stations)
        export_snapshot(
            outbox_records(rows, namespace=name), snap,
            catalog=catalog, mappings=mappings, metadata=metadata,
        )
        return snap

    def assert_checks(self, report):
        failed = {k: v for k, v in report["checks"].items() if v is False}
        self.assertEqual(failed, {}, report["examples"])

    def test_spike_injection_both_domains(self):
        cfg = self.v4_config(scenarios=("spike",), group_fraction=0.25)
        out, summary, manifest, _, report = self.run_pair(self.snapshot, cfg, "spike-both")
        self.assert_checks(report)
        self.assertIs(report["checks"]["injected_warnings_detected"], True)
        self.assertEqual(manifest["injector_version"], INJECTOR_V4_VERSION)
        self.assertGreater(summary["warning_scenarios"], 0)
        injected = report["warnings"]["injected"]
        self.assertEqual(injected["detection_rate"]["value"], 1.0)
        domains = {row["domain"] for row in injected["by_scenario"] if row["scenario"] == "spike"}
        self.assertEqual(domains, {"pm25", "weather"}, injected)
        # Advisory spikes never reduce usability and are not counted as repairs.
        self.assertEqual(report["coverage"]["pm25"]["retained"]["value"], 1.0)
        self.assertIsNone(report["repair_accuracy"]["value"])
        # Processor inputs carry no fault labels and still work with evaluator/ removed.
        hidden = self.root / "spike-no-eval"
        shutil.copytree(out, hidden)
        shutil.rmtree(hidden / "evaluator")
        self.assertEqual(process_run(hidden, mode="noisy")["decisions"],
                         process_run(out, mode="noisy")["decisions"])

    def test_flatline_injection_both_domains_and_precipitation_exempt(self):
        cfg = self.v4_config(scenarios=("flatline",), group_fraction=0.25)
        _, _, manifest, _, report = self.run_pair(self.snapshot, cfg, "flatline-both")
        self.assert_checks(report)
        self.assertIs(report["checks"]["injected_warnings_detected"], True)
        injected = report["warnings"]["injected"]
        self.assertEqual(injected["detection_rate"]["value"], 1.0)
        domains = {row["domain"] for row in injected["by_scenario"] if row["scenario"] == "flatline"}
        self.assertEqual(domains, {"pm25", "weather"}, injected)
        weather_vars = {item["variable"] for item in manifest["warning_scenarios"] if item["domain"] == "weather"}
        self.assertNotIn("precipitation", weather_vars)
        # paired_support sets surface_pressure constant in the baseline; never pick an already-flat run.
        self.assertNotIn("surface_pressure", weather_vars)
        self.assertEqual(report["coverage"]["pm25"]["retained"]["value"], 1.0)

    def test_flatline_with_unchanged_final_point(self):
        rows = [
            {"_id": f"pm-{h}", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
             "envelope": pm25_envelope(1, "a", h, val)}
            for h, val in enumerate((20, 25, 25, 20))
        ]
        rows.append({"_id": "wx-0", "topic": "weather_raw", "key": "grid:1", "published_at": None,
                     "envelope": weather_envelope(1, 0, weather_values(1, 0))})
        snap = self.export_custom("snap-unchanged-final", rows)
        cfg = self.v4_config(scenarios=("flatline",), group_fraction=1.0, domains=["pm25"])
        _, _, manifest, _, report = self.run_pair(snap, cfg, "flatline-unchanged-final")
        self.assert_checks(report)
        self.assertIs(report["checks"]["injected_warnings_detected"], True)
        self.assertEqual(len(manifest["warning_scenarios"]), 1)
        scenario = manifest["warning_scenarios"][0]
        # Only the two middle records (25, 25) need mutation; the final 20 remains a control delivery.
        self.assertEqual(len(scenario["mutated_record_numbers"]), 2)
        self.assertNotIn(scenario["target_record_number"], scenario["mutated_record_numbers"])

    def test_warning_scenarios_coexist_with_mixed_faults_and_groups(self):
        from api.report_builder import build_report
        from api.reports import public_evaluation

        cfg = self.v4_config(
            profile="mixed-15",
            faults=ROW_FAULTS,
            scenarios=GROUP_SCENARIOS + WARNING_SCENARIOS,
            group_fraction=0.1,
        )
        out, _, _, results, report = self.run_pair(self.snapshot, cfg, "mixed-v4")
        self.assert_checks(report)
        self.assertIs(report["checks"]["injected_warnings_detected"], True)
        scenarios_seen = {row["scenario"] for row in report["warnings"]["injected"]["by_scenario"]}
        self.assertEqual(scenarios_seen, {"spike", "flatline"})
        for mode in MODE_TOPICS:
            (out / mode / "results.json").write_text(json.dumps(results[mode]))
        built = build_report(out, synthetic=True)
        self.assertEqual(built["injector_version"], INJECTOR_V4_VERSION)
        example_faults = {item["fault"] for item in built["examples"]}
        self.assertTrue({"spike", "flatline"} <= example_faults, example_faults)
        pub = public_evaluation(report)
        self.assertNotIn("delivery_id", json.dumps(pub))

    def test_version_guards_and_v3_manifest_unchanged(self):
        for scenario in WARNING_SCENARIOS:
            with self.subTest(v3_scenario=scenario), self.assertRaisesRegex(ValueError, INJECTOR_VERSION):
                validate_config(config("mixed-30", ROW_FAULTS, (scenario,)))
            with self.subTest(v4_row_fault=scenario), self.assertRaisesRegex(ValueError, "fault_types"):
                validate_config(self.v4_config("single-fault", (scenario,)))
        with self.assertRaisesRegex(ValueError, "control"):
            validate_config(self.v4_config("control", (), ("spike",)))
        out = self.root / "v3-check"
        summary = build_paired(self.snapshot, out, config=config("mixed-30", ROW_FAULTS, GROUP_SCENARIOS))
        manifest = json.loads((out / "evaluator" / "manifest.json").read_text())
        self.assertEqual(manifest["injector_version"], INJECTOR_VERSION)
        self.assertNotIn("warning_scenarios", manifest)
        self.assertNotIn("warning_scenarios", summary)

    def test_v4_determinism_and_warning_config_affects_comparison_id(self):
        cfg_a = self.v4_config(scenarios=("flatline",), group_fraction=0.25)
        cfg_b = self.v4_config(scenarios=("flatline",), group_fraction=0.25, warnings={"flatline_length": 5})
        cfg_seed = self.v4_config(scenarios=("flatline",), group_fraction=0.25, seed=1)
        first, second, third, fourth = (
            self.root / "v4-a", self.root / "v4-b", self.root / "v4-len5", self.root / "v4-seed",
        )
        sum_a = build_paired(self.snapshot, first, config=cfg_a)
        sum_b = build_paired(self.snapshot, second, config=cfg_a)
        sum_c = build_paired(self.snapshot, third, config=cfg_b)
        build_paired(self.snapshot, fourth, config=cfg_seed)
        self.assertEqual(sum_a["comparison_id"], sum_b["comparison_id"])
        for name in ("normal/replay.jsonl", "noisy/replay.jsonl", "run.json", "evaluator/manifest.json"):
            self.assertEqual((first / name).read_bytes(), (second / name).read_bytes(), name)
        self.assertNotEqual(sum_a["comparison_id"], sum_c["comparison_id"])
        self.assertNotEqual((first / "noisy/replay.jsonl").read_bytes(), (fourth / "noisy/replay.jsonl").read_bytes())

    def test_spike_respects_bounded_weather_variables(self):
        # Humidity near 95% must spike downward to stay within [0, 100].
        base = {k: None for k in weather_values(1, 0)}
        rows_down = [
            {"_id": f"wx-{h}", "topic": "weather_raw", "key": "grid:1", "published_at": None,
             "envelope": weather_envelope(1, h, {**base, "relative_humidity_2m": val})}
            for h, val in enumerate((95, 96, 95, 94, 95))
        ]
        rows_down.append({"_id": "pm-0", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
                          "envelope": pm25_envelope(1, "a", 0, 10)})
        snap_down = self.export_custom("snap-rh-down", rows_down)
        cfg = self.v4_config(scenarios=("spike",), group_fraction=1.0, domains=["weather"])
        _, _, manifest, _, report = self.run_pair(snap_down, cfg, "rh-down")
        self.assert_checks(report)
        self.assertEqual(len(manifest["warning_scenarios"]), 1)
        spike_val = manifest["warning_scenarios"][0]["params"]["spike_value"]
        self.assertTrue(0 <= spike_val < 94, spike_val)
        self.assertIs(report["checks"]["injected_warnings_detected"], True)

        # High-MAD humidity around 50% cannot fit any valid spike inside [0, 100].
        rows_wide = [
            {"_id": f"wx-{h}", "topic": "weather_raw", "key": "grid:1", "published_at": None,
             "envelope": weather_envelope(1, h, {**base, "relative_humidity_2m": val})}
            for h, val in enumerate((20, 80, 20, 80, 50))
        ]
        rows_wide.append({"_id": "pm-0", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
                          "envelope": pm25_envelope(1, "a", 0, 10)})
        snap_wide = self.export_custom("snap-rh-wide", rows_wide)
        _, _, manifest_w, _, report_w = self.run_pair(snap_wide, cfg, "rh-wide")
        self.assertEqual(manifest_w["warning_scenarios"], [])
        self.assertIsNone(report_w["checks"]["injected_warnings_detected"])
        self.assertIsNone(report_w["warnings"]["injected"]["detection_rate"]["value"])
        self.assertIsNotNone(report_w["warnings"]["injected"]["detection_rate"]["reason"])

    def test_flatline_skips_when_spike_precedence_would_override(self):
        # Hours 0..5 are already flat (10); gap at hour 6 isolates hours 7..10 as the only
        # consecutive non-flat 4-hour run. With window=9, its prior is six 10s + three 100s
        # -> median 10, scale 1 -> 100 scores as spike, not flatline, so it must be skipped.
        points = [(h, 10) for h in range(6)] + [(7, 100), (8, 105), (9, 110), (10, 115)]
        rows = [
            {"_id": f"pm-{h}", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
             "envelope": pm25_envelope(1, "a", h, val)}
            for h, val in points
        ]
        rows.append({"_id": "wx-0", "topic": "weather_raw", "key": "grid:1", "published_at": None,
                     "envelope": weather_envelope(1, 0, weather_values(1, 0))})
        snap = self.export_custom("snap-precedence", rows)
        cfg = self.v4_config(scenarios=("flatline",), group_fraction=1.0, domains=["pm25"],
                             warnings={"window": 9, "min_history": 3})
        _, _, manifest, _, report = self.run_pair(snap, cfg, "flatline-precedence")
        self.assert_checks(report)
        self.assertEqual(manifest["warning_scenarios"], [])

    def test_non_canonical_unit_prior_is_skipped_conservatively(self):
        rows = [
            {"_id": "pm-0", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
             "envelope": pm25_envelope(1, "a", 0, 0.02, unit="mg/m3")},
            *[
                {"_id": f"pm-{h}", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
                 "envelope": pm25_envelope(1, "a", h, 20 + h)}
                for h in range(1, 5)
            ],
            {"_id": "wx-0", "topic": "weather_raw", "key": "grid:1", "published_at": None,
             "envelope": weather_envelope(1, 0, weather_values(1, 0))},
        ]
        snap = self.export_custom("snap-mgm3", rows)
        cfg = self.v4_config(scenarios=("spike",), group_fraction=1.0, domains=["pm25"])
        _, _, manifest, _, report = self.run_pair(snap, cfg, "spike-mgm3")
        self.assert_checks(report)
        self.assertEqual(manifest["warning_scenarios"], [])

    def test_evaluator_detects_missed_warning_and_unusable_advisory_value(self):
        cfg = self.v4_config(scenarios=("spike",), group_fraction=0.25)
        _, _, manifest, results, _ = self.run_pair(self.snapshot, cfg, "eval-mut")
        target = next(item for item in manifest["warning_scenarios"] if item["domain"] == "pm25")
        target_decision = next(d["decision"] for d in results["noisy"]["decisions"]
                               if d["key"] == target["target_delivery_id"])
        event_id = target_decision["identity"]["event_id"]

        missed = copy.deepcopy(results["noisy"])
        for entry in missed["warnings"]["entries"]:
            if entry["domain"] == "pm25" and entry["event_id"] == event_id:
                entry["status"] = "ok"
        report_missed = evaluate_paired(manifest, results["normal"], missed)
        self.assertFalse(report_missed["checks"]["injected_warnings_detected"])
        self.assertLess(report_missed["warnings"]["injected"]["detection_rate"]["value"], 1.0)

        unusable = copy.deepcopy(results["noisy"])
        for item in unusable["decisions"]:
            if item["key"] == target["target_delivery_id"]:
                item["decision"]["usable"] = False
        report_unusable = evaluate_paired(manifest, results["normal"], unusable)
        self.assertFalse(report_unusable["checks"]["faults_matched_expected"])
        self.assertFalse(report_unusable["checks"]["injected_warnings_detected"])

    def test_same_timestamp_multi_revision_group_is_skipped(self):
        rows = [
            {"_id": f"pm-{h}", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
             "envelope": pm25_envelope(1, "a", h, 10 + h)}
            for h in range(3)
        ] + [
            {"_id": "pm-3a", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
             "envelope": pm25_envelope(1, "a", 3, 20)},
            {"_id": "pm-3b", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
             "envelope": pm25_envelope(1, "a", 3, 22)},
            {"_id": "wx-0", "topic": "weather_raw", "key": "grid:1", "published_at": None,
             "envelope": weather_envelope(1, 0, weather_values(1, 0))},
        ]
        snap = self.export_custom("snap-tied-rev", rows)
        for scenario in WARNING_SCENARIOS:
            with self.subTest(scenario=scenario):
                cfg = self.v4_config(scenarios=(scenario,), group_fraction=1.0, domains=["pm25"])
                _, _, manifest, _, report = self.run_pair(snap, cfg, f"tied-rev-{scenario}")
                self.assert_checks(report)
                self.assertEqual(manifest["warning_scenarios"], [])

    def test_wind_direction_360_is_not_mutated_or_used_as_flatline_anchor(self):
        base = {k: None for k in weather_values(1, 0)}
        pm = {"_id": "pm-0", "topic": "air_quality_raw", "key": "openaq:1", "published_at": None,
              "envelope": pm25_envelope(1, "a", 0, 10)}

        anchor_rows = [
            {"_id": f"wx-{h}", "topic": "weather_raw", "key": "grid:1", "published_at": None,
             "envelope": weather_envelope(1, h, {**base, "wind_direction_10m": val})}
            for h, val in enumerate((360, 10, 20, 30))
        ] + [pm]
        snap_anchor = self.export_custom("snap-wd-anchor", anchor_rows)
        _, _, manifest_a, _, report_a = self.run_pair(
            snap_anchor, self.v4_config(scenarios=("flatline",), group_fraction=1.0, domains=["weather"]), "wd-anchor",
        )
        self.assert_checks(report_a)
        self.assertEqual(manifest_a["warning_scenarios"], [])

        target_rows = [
            {"_id": f"wx-{h}", "topic": "weather_raw", "key": "grid:1", "published_at": None,
             "envelope": weather_envelope(1, h, {**base, "wind_direction_10m": val})}
            for h, val in enumerate((0, 0, 0, 360))
        ] + [pm]
        snap_target = self.export_custom("snap-wd-target", target_rows)
        _, _, manifest_t, _, report_t = self.run_pair(
            snap_target, self.v4_config(scenarios=("spike",), group_fraction=1.0, domains=["weather"]), "wd-target",
        )
        self.assert_checks(report_t)
        self.assertEqual(manifest_t["warning_scenarios"], [])

    def test_v4_cli_round_trip(self):
        example = json.loads((ROOT / "config" / "quality-paired.example.json").read_text(encoding="utf-8"))
        cfg_path = self.root / "v4-example-enabled.json"
        cfg_path.write_text(json.dumps({**example, "enabled": True}), encoding="utf-8")
        out = self.root / "v4-cli"
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(main([
                "build", "--config", str(cfg_path), "--snapshot", str(self.snapshot),
                "--snapshot-id", self.snapshot_id, "--output-dir", str(out),
            ]), 0)
            for mode in MODE_TOPICS:
                self.assertEqual(main(["process", "--run-dir", str(out), "--mode", mode]), 0)
            self.assertEqual(main(["evaluate", "--run-dir", str(out)]), 0)
        report = json.loads((out / "evaluator" / "evaluation.json").read_text(encoding="utf-8"))
        self.assertEqual(report["injector_version"], INJECTOR_V4_VERSION)
        self.assert_checks(report)
        self.assertIs(report["checks"]["injected_warnings_detected"], True)
        self.assertGreater(report["warnings"]["injected"]["total"], 0)


if __name__ == "__main__":
    unittest.main()
