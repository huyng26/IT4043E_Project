"""Evaluator for paired normal/noisy multisource runs (P2.6), ``evaluation-v2``.

Only this module reads the evaluator manifest. It grades the noisy decisions
against the hand-written expectations and the *normal* run's decisions for the
same snapshot record (the normal run is a control, not absolute truth), then
compares current outputs:

* per fault and domain, and per weather variable: how many faulted deliveries
  produced exactly the expected disposition, added flags and repairs, kept
  untouched variables unchanged, and left destructive faults unusable;
* repair accuracy: deterministic repairs whose canonical value matches the normal
  value within ``VALUE_TOLERANCE``;
* control false positives: untouched deliveries whose decision differs;
* duplicate collapse, invalidating corrections that must not revive old values,
  and omitted intervals that must stay missing;
* coverage retained and aggregate error (PM2.5 station-hour means, weather
  per-variable values) on matched keys.

A rate with an empty denominator is ``null`` with a reason, never 0 or 1.
"""

import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from streaming.quality.paired_run import load_results, load_run_info
from streaming.quality.rules_v2 import select_current_v2

EVALUATION_VERSION = "evaluation-v2"
VALUE_TOLERANCE = 1e-9
TRANSPORT_FAULTS = frozenset({"duplicate_delivery", "delayed_delivery"})
WARNING_STATUSES = frozenset({"spike", "flatline"})
MAX_EXAMPLES = 5


def _rate(numerator: int, denominator: int, reason: str) -> dict[str, Any]:
    if denominator == 0:
        return {"value": None, "numerator": 0, "denominator": 0, "reason": reason}
    return {"value": numerator / denominator, "numerator": numerator,
            "denominator": denominator, "reason": None}


def _same(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(float(a), float(b), rel_tol=0.0, abs_tol=VALUE_TOLERANCE)


def _values(decision: Mapping[str, Any], variable: str | None = None) -> dict[str, Any]:
    """Usable canonical values that a downstream product would consume."""
    if decision["disposition"] != "accepted":
        return {}
    if decision["domain"] == "pm25":
        return {"pm25": decision["pm25"]["value_ug_m3"] if decision["usable"] else None}
    variables = decision["weather"]["variables"]
    names = [variable] if variable else sorted(variables)
    return {
        name: variables[name]["canonical_value"] if variables.get(name, {}).get("usable") else None
        for name in names
    }


def _affected_usable(decision: Mapping[str, Any], variable: str | None) -> bool:
    if decision["disposition"] != "accepted":
        return False
    if decision["domain"] == "pm25" or variable is None:
        return bool(decision["usable"])
    return bool(decision["weather"]["variables"].get(variable, {}).get("usable"))


def _grade(delivery: Mapping[str, Any], noisy: Mapping[str, Any], normal: Mapping[str, Any]) -> dict[str, Any]:
    expected = delivery["expected"]
    variable = expected["variable"]
    problems = []
    if (noisy["disposition"], noisy["reason"]) != (expected["disposition"], expected["reason"]):
        problems.append("disposition")
    if noisy["disposition"] == "accepted" and normal["disposition"] == "accepted":
        normal_flags, normal_actions = set(normal["quality_flags"]), set(normal["repair_actions"])
        if set(noisy["quality_flags"]) - normal_flags != set(expected["added_quality_flags"]) - normal_flags:
            problems.append("flags")
        if set(noisy["repair_actions"]) - normal_actions != set(expected["added_repair_actions"]) - normal_actions:
            problems.append("repairs")
        if variable is not None and noisy["domain"] == "weather":
            mine, theirs = noisy["weather"]["variables"], normal["weather"]["variables"]
            for name in set(mine) | set(theirs):
                if name == variable:
                    continue
                a, b = mine.get(name), theirs.get(name)
                if a is None or b is None or a["quality_flags"] != b["quality_flags"] or not _same(
                    a["canonical_value"], b["canonical_value"]
                ):
                    problems.append("other_variables_changed")
                    break
    value_ok = None
    if expected["value_preserved"]:
        a, b = _values(noisy, variable), _values(normal, variable)
        value_ok = a.keys() == b.keys() and all(_same(a[k], b[k]) for k in a)
        if not value_ok:
            problems.append("value")
    if expected["destructive"] and _affected_usable(noisy, variable):
        problems.append("destructive_value_still_usable")
    if (
        expected.get("usable_preserved")
        and _affected_usable(normal, variable)
        and not _affected_usable(noisy, variable)
    ):
        problems.append("advisory_value_became_unusable")
    return {"matched": not problems, "problems": problems, "value_ok": value_ok}


def _key(decision: Mapping[str, Any]) -> tuple[str, str]:
    return decision["domain"], decision["identity"]["event_id"]


def _pm25_hourly(current: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], float]:
    sums: dict[tuple[str, str], list[float]] = defaultdict(list)
    for decision in current:
        if decision["domain"] == "pm25" and decision["usable"]:
            identity = decision["identity"]
            sums[(identity["station_id"], identity["period_start"])].append(
                float(decision["pm25"]["value_ug_m3"]))
    return {key: sum(v) / len(v) for key, v in sums.items()}


def _weather_points(current: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], float]:
    points = {}
    for decision in current:
        if decision["domain"] != "weather":
            continue
        for name, variable in decision["weather"]["variables"].items():
            if variable["usable"]:
                points[(decision["identity"]["event_id"], name)] = float(variable["canonical_value"])
    return points


def _error(normal: Mapping, noisy: Mapping, reason: str) -> dict[str, Any]:
    matched = sorted(set(normal) & set(noisy))
    errors = [abs(normal[k] - noisy[k]) for k in matched]
    return {
        "reference_keys": len(normal),
        "matched_keys": len(matched),
        "missing_in_noisy": len(set(normal) - set(noisy)),
        "extra_in_noisy": len(set(noisy) - set(normal)),
        "mean_absolute_error": sum(errors) / len(errors) if errors else None,
        "max_absolute_error": max(errors) if errors else None,
        "reason": None if errors else reason,
    }


def evaluate_paired(manifest: Mapping[str, Any], normal_results: Mapping[str, Any],
                    noisy_results: Mapping[str, Any]) -> dict[str, Any]:
    runs = manifest["runs"]
    for mode, results in (("normal", normal_results), ("noisy", noisy_results)):
        if results["run_id"] != runs[mode]["run_id"] or results["input"]["sha256"] != runs[mode]["replay"]["sha256"]:
            raise ValueError(f"{mode} results do not belong to this manifest's {mode} replay")
        if results["rule_version"] != manifest["rule_version"]:
            raise ValueError("results and manifest use different rule versions")
    normal_by_delivery = {d["key"]: d["decision"] for d in normal_results["decisions"]}
    normal_by_record = {
        d["record_number"]: normal_by_delivery[d["delivery_id"]] for d in manifest["normal_deliveries"]
    }
    noisy_by_delivery = {d["key"]: d["decision"] for d in noisy_results["decisions"]}
    if set(noisy_by_delivery) != {d["delivery_id"] for d in manifest["deliveries"]}:
        raise ValueError("noisy results do not cover exactly the planned deliveries")

    by_fault: dict[tuple[str, str], dict[str, Any]] = {}
    by_variable: dict[str, dict[str, int]] = defaultdict(lambda: {"faulted": 0, "matched": 0})
    repair = {"assessed": 0, "correct": 0}
    control = defaultdict(lambda: {"deliveries": 0, "false_positives": 0})
    duplicates = {"deliveries": 0, "identical_decisions": 0}
    examples: list[dict[str, Any]] = []
    for delivery in manifest["deliveries"]:
        noisy = noisy_by_delivery[delivery["delivery_id"]]
        normal = normal_by_record[delivery["record_number"]]
        domain, role = delivery["domain"], delivery["role"]
        if role == "control":
            control[domain]["deliveries"] += 1
            if noisy != normal:
                control[domain]["false_positives"] += 1
                if len(examples) < MAX_EXAMPLES:
                    examples.append({"delivery_id": delivery["delivery_id"], "problem": "control_changed"})
            continue
        if role == "duplicate":
            duplicates["deliveries"] += 1
            duplicates["identical_decisions"] += noisy == noisy_by_delivery[delivery["duplicate_of"]]
            continue
        grade = _grade(delivery, noisy, normal)
        bucket = by_fault.setdefault((delivery["fault"], domain), {"faulted": 0, "matched": 0, "problems": defaultdict(int)})
        bucket["faulted"] += 1
        bucket["matched"] += grade["matched"]
        for problem in grade["problems"]:
            bucket["problems"][problem] += 1
        variable = delivery["expected"]["variable"]
        if domain == "weather" and variable:
            by_variable[variable]["faulted"] += 1
            by_variable[variable]["matched"] += grade["matched"]
        if delivery["expected"]["value_preserved"] and delivery["fault"] not in TRANSPORT_FAULTS:
            repair["assessed"] += 1
            repair["correct"] += bool(grade["value_ok"]) and "repairs" not in grade["problems"]
        if not grade["matched"] and len(examples) < MAX_EXAMPLES:
            examples.append({"delivery_id": delivery["delivery_id"], "fault": delivery["fault"],
                             "problems": grade["problems"]})

    normal_current = select_current_v2(normal_by_delivery.values())
    noisy_current = select_current_v2(noisy_by_delivery.values())
    normal_keys = {_key(d): d for d in normal_current}
    noisy_keys = {_key(d): d for d in noisy_current}

    corrections = [d for d in manifest["deliveries"] if d["role"] == "correction"]
    not_revived = 0
    for delivery in corrections:
        decision = noisy_by_delivery[delivery["delivery_id"]]
        winner = noisy_keys.get(_key(decision)) if decision["disposition"] == "accepted" else None
        not_revived += winner is not None and winner == decision and not _values_any_usable(winner)
    omitted_events = {
        _key(normal_by_record[n])
        for group in manifest["omitted_groups"] for n in group["record_numbers"]
        if normal_by_record[n]["disposition"] == "accepted"
    }

    coverage: dict[str, Any] = {}
    usable_pm25 = [sum(1 for d in cur if d["domain"] == "pm25" and d["usable"]) for cur in (normal_current, noisy_current)]
    coverage["pm25"] = {"normal_usable": usable_pm25[0], "noisy_usable": usable_pm25[1],
                        "retained": _rate(usable_pm25[1], usable_pm25[0], "no usable normal PM2.5 observations")}
    variables = sorted({name for d in normal_current if d["domain"] == "weather" for name in d["weather"]["variables"]})
    for name in variables:
        counts = [sum(1 for d in cur if d["domain"] == "weather"
                      and d["weather"]["variables"].get(name, {}).get("usable")) for cur in (normal_current, noisy_current)]
        coverage[f"weather:{name}"] = {"normal_usable": counts[0], "noisy_usable": counts[1],
                                       "retained": _rate(counts[1], counts[0], f"no usable normal {name} values")}

    weather_normal, weather_noisy = _weather_points(normal_current), _weather_points(noisy_current)
    aggregate = {"pm25_station_hour_mean": _error(_pm25_hourly(normal_current), _pm25_hourly(noisy_current),
                                                  "no matched usable PM2.5 station-hours")}
    for name in variables:
        aggregate[f"weather:{name}"] = _error(
            {k: v for k, v in weather_normal.items() if k[1] == name},
            {k: v for k, v in weather_noisy.items() if k[1] == name},
            f"no matched usable {name} values",
        )

    normal_warn_map = {
        (e["domain"], e["event_id"], e["variable"]): e["status"]
        for e in normal_results.get("warnings", {}).get("entries", ())
    }
    noisy_warn_map = {
        (e["domain"], e["event_id"], e["variable"]): e["status"]
        for e in noisy_results.get("warnings", {}).get("entries", ())
    }
    injected_warnings = list(manifest.get("warning_scenarios") or ())
    by_warning: dict[tuple[str, str], dict[str, int]] = {}
    warning_detected = 0
    targeted_keys: set[tuple[str, str, str | None]] = set()
    for item in injected_warnings:
        target_id = item["target_delivery_id"]
        if target_id not in noisy_by_delivery or item["target_record_number"] not in normal_by_record:
            raise ValueError(f"manifest warning scenario references unknown delivery {target_id!r}")
        scenario, domain, variable = item["scenario"], item["domain"], item["variable"]
        bucket = by_warning.setdefault((scenario, domain), {"injected": 0, "detected": 0})
        bucket["injected"] += 1
        decision = noisy_by_delivery[target_id]
        normal_decision = normal_by_record[item["target_record_number"]]
        usable_ok = not _affected_usable(normal_decision, variable) or _affected_usable(decision, variable)
        observed = None
        is_winner = False
        if decision["disposition"] == "accepted":
            wkey = (domain, decision["identity"]["event_id"], variable)
            targeted_keys.add(wkey)
            is_winner = noisy_keys.get(_key(decision)) == decision
            observed = noisy_warn_map.get(wkey)
        if is_winner and usable_ok and observed == item["expected_warning"]:
            bucket["detected"] += 1
            warning_detected += 1
        elif len(examples) < MAX_EXAMPLES:
            examples.append({
                "delivery_id": target_id,
                "fault": scenario,
                "problem": "expected_warning_missed",
                "expected": item["expected_warning"],
                "observed": observed,
            })
    untargeted_new = {"spike": 0, "flatline": 0}
    for wkey, status in noisy_warn_map.items():
        if (
            status in WARNING_STATUSES
            and wkey not in targeted_keys
            and normal_warn_map.get(wkey) not in WARNING_STATUSES
        ):
            untargeted_new[status] += 1

    faulted_total = sum(b["faulted"] for b in by_fault.values())
    no_op = not manifest["fault_types"] and not manifest["group_scenarios"]
    checks = {
        "faults_matched_expected": all(b["matched"] == b["faulted"] for b in by_fault.values()),
        "no_control_false_positives": all(c["false_positives"] == 0 for c in control.values()),
        "duplicates_collapsed": duplicates["identical_decisions"] == duplicates["deliveries"]
        and len(noisy_keys) == len({_key(d["decision"]) for d in noisy_results["decisions"]
                                     if d["decision"]["disposition"] == "accepted"}),
        "no_new_logical_events": set(noisy_keys) <= set(normal_keys),
        "corrections_not_revived": not_revived == len(corrections),
        "omitted_intervals_missing": not (omitted_events & set(noisy_keys)),
        "injected_warnings_detected": (warning_detected == len(injected_warnings)) if injected_warnings else None,
        "no_op_control_equivalent": (normal_current == noisy_current) if no_op else None,
    }
    return {
        "evaluation_version": EVALUATION_VERSION,
        "comparison_id": manifest["comparison_id"],
        "rule_version": manifest["rule_version"],
        "injector_version": manifest["injector_version"],
        "profile": manifest["profile"],
        "seed": manifest["seed"],
        "value_tolerance": VALUE_TOLERANCE,
        "checks": checks,
        "faults": [
            {"fault": fault, "domain": domain, "faulted": b["faulted"], "matched": b["matched"],
             "match_rate": _rate(b["matched"], b["faulted"], "no faulted deliveries"),
             "problems": dict(sorted(b["problems"].items()))}
            for (fault, domain), b in sorted(by_fault.items())
        ],
        "faulted_deliveries": faulted_total,
        "weather_variables": {
            name: {**v, "match_rate": _rate(v["matched"], v["faulted"], "no faulted deliveries")}
            for name, v in sorted(by_variable.items())
        },
        "repair_accuracy": _rate(repair["correct"], repair["assessed"], "no deterministic repairs were injected"),
        "control_false_positives": {
            domain: {**c, "rate": _rate(c["false_positives"], c["deliveries"], "no control deliveries")}
            for domain, c in sorted(control.items())
        },
        "duplicates": duplicates,
        "corrections": {"injected": len(corrections), "not_revived": not_revived},
        "omitted_groups": len(manifest["omitted_groups"]),
        "coverage": coverage,
        "aggregate_error": aggregate,
        "warnings": {
            "normal": normal_results["warnings"]["counts"],
            "noisy": noisy_results["warnings"]["counts"],
            "injected": {
                "total": len(injected_warnings),
                "detected": warning_detected,
                "detection_rate": _rate(
                    warning_detected, len(injected_warnings),
                    "no spike or flatline scenarios were injected",
                ),
                "by_scenario": [
                    {
                        "scenario": scenario,
                        "domain": domain,
                        "injected": b["injected"],
                        "detected": b["detected"],
                        "detection_rate": _rate(b["detected"], b["injected"], "no scenarios injected"),
                    }
                    for (scenario, domain), b in sorted(by_warning.items())
                ],
                "untargeted_new": untargeted_new,
            },
        },
        "examples": examples,
    }


def _values_any_usable(decision: Mapping[str, Any]) -> bool:
    return any(v is not None for v in _values(decision).values())


def evaluate_run_dir(run_dir: Path) -> dict[str, Any]:
    run_dir = Path(run_dir)
    load_run_info(run_dir)
    manifest = json.loads((run_dir / "evaluator" / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("schema_version") != 2:
        raise ValueError("unsupported paired manifest schema_version")
    normal = load_results(run_dir / "normal" / "results.json", mode="normal")
    noisy = load_results(run_dir / "noisy" / "results.json", mode="noisy")
    report = evaluate_paired(manifest, normal, noisy)
    (run_dir / "evaluator" / "evaluation.json").write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")
    return report
