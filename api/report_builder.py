"""Prepare one public comparison report from a finished P2 paired run (offline).

    python -m api.report_builder --run-dir data/outputs/p2/<run> --output-dir <QUALITY_REPORT_DIR>

Run this as the evaluator, never inside a processor: it reads the evaluator
manifest. The API reads only the file written here. The report has the aggregate
evaluation, matched normal/noisy series and a few curated before/after examples;
it has no delivery IDs and no expected answers.
"""

import argparse
import base64
import json
import sys
from collections import defaultdict
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from api.quality import excerpt
from api.reports import ID_PATTERN, REPORT_KIND, REPORT_VERSION, public_evaluation
from streaming.quality.paired_run import load_results, load_run_info
from streaming.quality.rules_v2 import WEATHER_UNITS, select_current_v2
from streaming.quality_paired_evaluation import evaluate_paired

MAX_SERIES = 120
MAX_POINTS = 1000
EXAMPLES = ("numeric_string", "supported_unit_variation", "malformed_payload", "integrity_mismatch",
            "impossible_value", "missing_value", "correction_to_null", "spike", "flatline")


def _replay(path: Path) -> dict[str, Any]:
    """delivery ID -> received envelope, or None when it is not JSON."""
    envelopes = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        wrapper = json.loads(line)
        try:
            envelopes[wrapper["delivery_id"]] = json.loads(base64.b64decode(wrapper["payload_base64"]))
        except ValueError:
            envelopes[wrapper["delivery_id"]] = None
    return envelopes


def _received(envelope: Any, domain: str, name: str) -> tuple[Any, Any]:
    if not isinstance(envelope, dict):
        return None, None
    if domain == "pm25":
        return envelope.get("value"), envelope.get("unit")
    return (envelope.get("values") or {}).get(name), (envelope.get("units") or {}).get(name)


def _processed(decision: Mapping[str, Any] | None, name: str) -> dict[str, Any] | None:
    """Value, flags and repairs of one variable of an accepted decision."""
    if decision is None or decision["disposition"] != "accepted":
        return None
    if decision["domain"] == "pm25":
        return {"value": decision["pm25"]["value_ug_m3"] if decision["usable"] else None,
                "flags": decision["quality_flags"], "repairs": decision["repair_actions"]}
    variable = decision["weather"]["variables"].get(name)
    if variable is None:
        return None
    stamps = [a for a in decision["repair_actions"] if a.startswith("timestamp_")]
    return {"value": variable["canonical_value"] if variable["usable"] else None,
            "flags": variable["quality_flags"], "repairs": variable["repair_actions"] + stamps}


def _number(value: Any) -> float | None:
    """A JSON number only: a string is not representable on an axis."""
    return float(value) if type(value) in (int, float) else None


def _point(time, normal, deliveries, name, domain, winner, omitted) -> dict[str, Any]:
    first = deliveries[0] if deliveries else None
    raw, unit = _received(first["envelope"], domain, name) if first else (None, None)
    point = {
        "time": time, "normal": normal["value"],
        "noisy_raw": _number(raw), "noisy_raw_text": excerpt(raw), "noisy_raw_unit": excerpt(unit),
        "noisy": winner["value"] if winner else None,
        "flags": list(winner["flags"]) if winner else [],
        "repairs": list(winner["repairs"]) if winner else [],
    }
    if omitted or not deliveries:
        state = "omitted"
    elif any(d["correction"] for d in deliveries):
        state = "corrected"
    elif winner is None:
        state = "quarantined"
    elif winner["value"] is None and normal["value"] is not None:
        state = "unusable"
    elif set(winner["repairs"]) - set(normal["repairs"]):
        state = "repaired"
    else:
        state = "unchanged"
    return {**point, "state": state}


def build_report(run_dir: Path, *, synthetic: bool = False) -> dict[str, Any]:
    run_dir = Path(run_dir)
    info = load_run_info(run_dir)
    manifest = json.loads((run_dir / "evaluator" / "manifest.json").read_text(encoding="utf-8"))
    results = {mode: load_results(run_dir / mode / "results.json", mode=mode)
               for mode in ("normal", "noisy")}
    evaluation = evaluate_paired(manifest, results["normal"], results["noisy"])
    noisy_decisions = {d["key"]: d["decision"] for d in results["noisy"]["decisions"]}
    normal_decisions = {d["key"]: d["decision"] for d in results["normal"]["decisions"]}
    by_record = {d["record_number"]: normal_decisions[d["delivery_id"]]
                 for d in manifest["normal_deliveries"]}
    received = _replay(run_dir / "noisy" / "replay.jsonl")

    event_of = {number: decision["identity"]["event_id"]
                for number, decision in by_record.items() if decision["disposition"] == "accepted"}
    deliveries = defaultdict(list)  # event ID -> received deliveries, in release order
    for delivery in manifest["deliveries"]:
        event = event_of.get(delivery["record_number"])
        if event:
            deliveries[event].append({"envelope": received[delivery["delivery_id"]],
                                      "correction": delivery["role"] == "correction"})
    omitted = {event_of[n] for g in manifest["omitted_groups"] for n in g["record_numbers"] if n in event_of}
    normal_current = select_current_v2(normal_decisions.values())
    noisy_current = {d["identity"]["event_id"]: d for d in select_current_v2(noisy_decisions.values())}

    series: dict[tuple, dict[str, Any]] = {}
    for decision in normal_current:
        identity, domain = decision["identity"], decision["domain"]
        event = identity["event_id"]
        names = ["pm25"] if domain == "pm25" else sorted(decision["weather"]["variables"])
        for name in names:
            if domain == "pm25":
                key = (domain, identity["station_id"], identity["sensor_id"], name)
                time, unit = identity["period_start"], "µg/m³"
            else:
                key = (domain, identity["location_id"], identity["model"], name)
                time, unit = identity["valid_time"], WEATHER_UNITS[name][0] if name in WEATHER_UNITS else None
            entry = series.setdefault(key, {
                "domain": domain, "entity_id": key[1], "source_id": key[2], "variable": name,
                "unit": unit, "points": []})
            entry["points"].append(_point(
                time, _processed(decision, name), deliveries.get(event, []), name, domain,
                _processed(noisy_current.get(event), name), event in omitted))
    ordered = [series[key] for key in sorted(series)]
    for entry in ordered:
        entry["points"].sort(key=lambda p: p["time"])
    truncated = len(ordered) > MAX_SERIES or any(len(s["points"]) > MAX_POINTS for s in ordered)
    ordered = [{**s, "points": s["points"][:MAX_POINTS]} for s in ordered[:MAX_SERIES]]

    defects = {}
    for domain in manifest["domains"]:
        # Before any injection: what the source data already got wrong.
        own = [d for d in by_record.values() if d["domain"] == domain]
        defects[domain] = {
            "records": len(own),
            "quarantined": sum(d["disposition"] == "quarantined" for d in own),
            "flagged": sum(bool(d["quality_flags"]) for d in own),
        }
    if not ID_PATTERN.fullmatch(manifest["comparison_id"]):
        raise ValueError("comparison_id is not a safe report name")
    return {
        "kind": REPORT_KIND,
        "report_version": REPORT_VERSION,
        "synthetic": synthetic,
        "comparison_id": manifest["comparison_id"],
        "rule_version": manifest["rule_version"],
        "snapshot_id": info["snapshot_id"],
        "seed": manifest["seed"],
        "profile": manifest["profile"],
        "injector_version": manifest["injector_version"],
        "runs": {mode: {"run_id": run["run_id"], "deliveries": run["replay"]["deliveries"]}
                 for mode, run in manifest["runs"].items()},
        "corruption": {
            "input_records": manifest["input_record_count"],
            "selected_fraction": manifest["selected_input_fraction"],
            "selected_records": manifest["selected_record_count"],
            "effective_fraction": manifest["effective_corrupted_fraction"],
        },
        "natural_defects": defects,
        "evaluation": public_evaluation(evaluation),
        "series": ordered,
        "series_reason": "the series were truncated to the report limits" if truncated else None,
        "examples": _examples(manifest, by_record, noisy_decisions, received),
    }


def _examples(manifest, by_record, noisy_decisions, received) -> list[dict[str, Any]]:
    """At most one curated before/after pair per fault and domain."""
    examples, seen = [], set()
    for delivery in manifest["deliveries"]:
        fault, domain = delivery["fault"], delivery["domain"]
        normal = by_record[delivery["record_number"]]
        if (fault not in EXAMPLES or (fault, domain) in seen or delivery["role"] == "duplicate"
                or normal["disposition"] != "accepted"):
            continue
        if domain == "pm25":
            name = "pm25"
        else:
            name = delivery["expected"]["variable"] or sorted(normal["weather"]["variables"])[0]
        before = _processed(normal, name)
        if before is None or before["value"] is None:
            continue  # nothing to compare with
        seen.add((fault, domain))
        decision = noisy_decisions[delivery["delivery_id"]]
        envelope = received[delivery["delivery_id"]]
        raw, unit = _received(envelope, domain, name)
        after = _processed(decision, name)
        identity = normal["identity"]
        examples.append({
            "fault": fault, "domain": domain, "variable": name,
            "entity_id": identity.get("station_id") or identity.get("location_id"),
            "time": identity.get("period_start") or identity.get("valid_time"),
            "reference_value": before["value"],
            "received_value": excerpt(raw), "received_unit": excerpt(unit),
            "received_readable": envelope is not None,
            "processed_value": after["value"] if after else None,
            "disposition": decision["disposition"], "reason": decision["reason"],
            "flags": after["flags"] if after else [], "repairs": after["repairs"] if after else [],
        })
    return sorted(examples, key=lambda e: (EXAMPLES.index(e["fault"]), e["domain"]))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run-dir", required=True, type=Path, help="processed paired run directory")
    parser.add_argument("--output-dir", required=True, type=Path, help="the API's QUALITY_REPORT_DIR")
    parser.add_argument("--synthetic", action="store_true", help="label the input snapshot as synthetic")
    args = parser.parse_args(argv)
    report = build_report(args.run_dir, synthetic=args.synthetic)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    target = args.output_dir / f"{report['comparison_id']}.json"
    with target.open("x", encoding="utf-8") as stream:  # never overwrite prepared evidence
        json.dump(report, stream, ensure_ascii=False, sort_keys=True)
        stream.write("\n")
    print(target)
    return 0


if __name__ == "__main__":
    sys.exit(main())
