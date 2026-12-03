"""Paired normal/noisy multisource experiment builder (P2.1–P2.4).

``build`` reads a verified frozen multisource snapshot (``collectors.snapshot``)
and writes, into a new directory::

    run.json                 processor-safe run context (no labels)
    normal/replay.jsonl      wrapper v2, mode=normal: every snapshot payload unchanged
    noisy/replay.jsonl       wrapper v2, mode=noisy: versioned deterministic mutations
    evaluator/manifest.json  evaluator-only: faults, original hashes, expected outcomes

Both runs share one comparison ID, snapshot, rules version and seed, but have
distinct run IDs and exact topics (``quality_replay_normal``/``_noisy``).
Selection uses a SHA-256 score of the seed, record and label, never ``hash()``.
Expected outcomes are written by hand per fault; they are not obtained by running
the rules. Then::

    python3 -m streaming.quality_paired build --config cfg.json --snapshot SNAP --output-dir RUN
    python3 -m streaming.quality_paired process --run-dir RUN --mode normal
    python3 -m streaming.quality_paired process --run-dir RUN --mode noisy
    python3 -m streaming.quality_paired evaluate --run-dir RUN

``process`` uses only ``run.json`` and the replay file; it never reads the
manifest. ``evaluate`` is the only step that does.
"""

import argparse
import base64
import hashlib
import json
import math
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta, timezone
from pathlib import Path
from typing import Any

from collectors.snapshot import load_snapshot
from models import MeasurementEvent, canonical_json, digest, timestamp, utc_time
from streaming.quality.contracts_v2 import (
    DOMAINS,
    MODE_TOPICS,
    TOPIC_DOMAINS,
    build_wrapper_v2,
)
from streaming.quality.rules_v2 import SUPPORTED_RULE_VERSIONS, weather_hashes
from streaming.quality.warnings import validate_warning_config

CONFIG_SCHEMA_VERSION = 2
RUN_SCHEMA_VERSION = 2
MANIFEST_V2_SCHEMA_VERSION = 2
INJECTOR_VERSION = "injector-v3-multisource"
INJECTOR_VERSIONS = (INJECTOR_VERSION,)

ROW_FAULTS = (
    "duplicate_delivery",
    "delayed_delivery",
    "numeric_string",
    "equivalent_timezone",
    "supported_unit_variation",
    "missing_value",
    "impossible_value",
    "unsupported_unit",
    "malformed_payload",
    "integrity_mismatch",
)
GROUP_SCENARIOS = ("missing_interval", "correction_to_null")
PROFILES = ("control", "single-fault", "mixed")
# Selected-input presets for the mixed profile; not real-world noise estimates.
PRESET_FRACTIONS = {"mixed-5": 0.05, "mixed-15": 0.15, "mixed-30": 0.30}
DEFAULT_GROUP_FRACTION = 0.1

RUN_FILE = "run.json"
REPLAY_FILE = "replay.jsonl"
MANIFEST_FILE = "manifest.json"
EVALUATOR_DIR = "evaluator"

_OFFSET = timezone(timedelta(hours=7))
_LAG = timedelta(hours=1)
_PM25_UNITS = frozenset({"ug/m3", "µg/m³", "μg/m³"})
# Injector-owned copy of the canonical weather units, written independently of
# the rules so a rules bug cannot silently define its own expected answer.
_WEATHER_CANONICAL = {
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "surface_pressure": "hPa",
    "wind_speed_10m": "m/s",
    "wind_direction_10m": "°",
    "precipitation": "mm",
}
# variable -> (new unit, value transform, expected repair action)
_WEATHER_UNIT_VARIANTS = {
    "temperature_2m": ("°F", lambda x: x * 9 / 5 + 32, "unit_converted_to_canonical"),
    "relative_humidity_2m": ("fraction", lambda x: x / 100, "unit_converted_to_canonical"),
    "surface_pressure": ("Pa", lambda x: x * 100, "unit_converted_to_canonical"),
    "wind_speed_10m": ("km/h", lambda x: x * 3.6, "unit_converted_to_canonical"),
    "wind_direction_10m": ("deg", lambda x: x, "unit_alias_normalized"),
    "precipitation": ("cm", lambda x: x / 10, "unit_converted_to_canonical"),
}
# variable -> physically impossible replacement for a valid value
_WEATHER_IMPOSSIBLE = {
    "temperature_2m": lambda x: -300,
    "relative_humidity_2m": lambda x: 150,
    "surface_pressure": lambda x: -abs(x) - 1,
    "wind_speed_10m": lambda x: -abs(x) - 1,
    "wind_direction_10m": lambda x: 400,
    "precipitation": lambda x: -abs(x) - 1,
}


@dataclass(frozen=True)
class _Record:
    number: int  # zero-based snapshot record_number
    topic: str
    domain: str
    key: bytes | None
    raw: bytes
    sha256: str
    envelope: dict[str, Any]


@dataclass(frozen=True)
class _Mutation:
    payload: bytes | None  # None keeps the original bytes
    params: dict[str, Any]
    expected: dict[str, Any]


def stable_score(seed: int, record_key: str, label: str) -> int:
    material = canonical_json([seed, record_key, label]).encode()
    return int.from_bytes(hashlib.sha256(material).digest()[:8], "big")


def _score(seed: int, record: _Record, label: str) -> tuple[int, int]:
    return stable_score(seed, f"{record.number}:{record.sha256}", label), record.number


def _bytes(envelope: Mapping[str, Any]) -> bytes:
    return canonical_json(envelope).encode("utf-8")


def _expected(
    disposition: str = "accepted",
    *,
    reason: str | None = None,
    flags: tuple[str, ...] = (),
    actions: tuple[str, ...] = (),
    variable: str | None = None,
    value_preserved: bool = False,
    destructive: bool = False,
) -> dict[str, Any]:
    return {
        "disposition": disposition,
        "reason": reason,
        "added_quality_flags": sorted(flags),
        "added_repair_actions": sorted(actions),
        "variable": variable,
        "value_preserved": value_preserved,
        "destructive": destructive,
    }


def _is_number(value: object) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


# --- Hash refresh for coherent content mutations -------------------------


def _refresh_pm25(envelope: dict[str, Any]) -> dict[str, Any]:
    if "revision_hash" in envelope:
        envelope["revision_hash"] = MeasurementEvent.from_dict(envelope).revision_hash
    return envelope


def _refresh_weather(envelope: dict[str, Any]) -> dict[str, Any]:
    event_id, revision, vintage = weather_hashes(
        location_id=envelope["location_id"],
        model=envelope["model"],
        valid_time=timestamp(utc_time(envelope["valid_time"], "valid_time")),
        available_at=envelope["available_at"],
        values=envelope["values"],
        units=envelope["units"],
        provider_payload=envelope["provider_payload"],
    )
    envelope.update(event_id=event_id, revision_hash=revision, vintage_id=vintage)
    return envelope


# --- PM2.5 faults ---------------------------------------------------------


def _pm25_fault(fault: str, record: _Record, seed: int) -> _Mutation | None:
    env = dict(record.envelope)
    value, unit = env.get("value"), env.get("unit")
    if fault == "numeric_string":
        if not _is_number(value):
            return None
        env["value"] = f" {json.dumps(value)} "  # claimed hash stays the baseline's
        return _Mutation(_bytes(env), {"format": "padded_json_number"},
                         _expected(actions=("numeric_string_parsed",), value_preserved=True))
    if fault == "equivalent_timezone":
        for field in ("period_start", "period_end", "collected_at", "ingested_at"):
            env[field] = utc_time(env[field], field).astimezone(_OFFSET).isoformat()
        return _Mutation(_bytes(env), {"utc_offset": "+07:00"},
                         _expected(actions=("timestamp_normalized_to_utc",), value_preserved=True))
    if fault == "supported_unit_variation":
        if not _is_number(value) or unit not in _PM25_UNITS:
            return None
        env.update(value=value / 1000, unit="mg/m3")
        return _Mutation(_bytes(_refresh_pm25(env)), {"unit": "mg/m3", "value_scale": 0.001},
                         _expected(actions=("unit_converted_to_ug_m3",), value_preserved=True))
    if fault == "missing_value":
        if value is None:
            return None
        env["value"] = None
        return _Mutation(_bytes(_refresh_pm25(env)), {"value": None},
                         _expected(flags=("missing_value",), destructive=True))
    if fault == "impossible_value":
        if not _is_number(value) or value <= 0:
            return None
        env["value"] = -value
        return _Mutation(_bytes(_refresh_pm25(env)), {"negated": True},
                         _expected(flags=("negative_concentration",), destructive=True))
    if fault == "unsupported_unit":
        if not _is_number(value) or unit not in _PM25_UNITS:
            return None
        env["unit"] = "ppb"
        return _Mutation(_bytes(_refresh_pm25(env)), {"unit": "ppb"},
                         _expected(flags=("unsupported_unit",), destructive=True))
    if fault == "integrity_mismatch":
        if not _is_number(value) or "revision_hash" not in env:
            return None
        env["value"] = value + 1  # stale claimed revision hash on purpose
        return _Mutation(_bytes(env), {"value_delta": 1, "stale_hash": "revision_hash"},
                         _expected("quarantined", reason="integrity_mismatch", destructive=True))
    return _common_fault(fault, record)


# --- Weather faults -------------------------------------------------------


def _weather_variable(record: _Record, seed: int, fault: str) -> str | None:
    """Pick one variable with a numeric value in its canonical unit."""
    values, units = record.envelope["values"], record.envelope["units"]
    eligible = sorted(
        name for name, canonical in _WEATHER_CANONICAL.items()
        if name in values and _is_number(values[name]) and units.get(name) == canonical
    )
    if not eligible:
        return None
    return min(eligible, key=lambda name: stable_score(seed, f"{record.number}:{record.sha256}:{name}", fault))


def _weather_fault(fault: str, record: _Record, seed: int) -> _Mutation | None:
    env = json.loads(record.raw)
    if fault == "equivalent_timezone":
        for field in ("valid_time", "available_at", "collected_at", "ingested_at"):
            env[field] = utc_time(env[field], field).astimezone(_OFFSET).isoformat()
        return _Mutation(_bytes(env), {"utc_offset": "+07:00"},
                         _expected(actions=("timestamp_normalized_to_utc",), value_preserved=True))
    if fault in ("malformed_payload", "duplicate_delivery", "delayed_delivery"):
        return _common_fault(fault, record)
    name = _weather_variable(record, seed, fault)
    if name is None:
        return None
    value = env["values"][name]
    flag = lambda f: (f"{name}:{f}",)  # noqa: E731
    if fault == "numeric_string":
        env["values"][name] = f" {json.dumps(value)} "  # hashes stay the baseline's
        return _Mutation(_bytes(env), {"variable": name, "format": "padded_json_number"},
                         _expected(actions=("numeric_string_parsed",), variable=name, value_preserved=True))
    if fault == "supported_unit_variation":
        unit, transform, action = _WEATHER_UNIT_VARIANTS[name]
        env["values"][name], env["units"][name] = transform(value), unit
        return _Mutation(_bytes(_refresh_weather(env)), {"variable": name, "unit": unit},
                         _expected(actions=(action,), variable=name, value_preserved=True))
    if fault == "missing_value":
        env["values"][name] = None
        return _Mutation(_bytes(_refresh_weather(env)), {"variable": name, "value": None},
                         _expected(flags=flag("missing_value"), variable=name, destructive=True))
    if fault == "impossible_value":
        env["values"][name] = _WEATHER_IMPOSSIBLE[name](value)
        return _Mutation(_bytes(_refresh_weather(env)), {"variable": name},
                         _expected(flags=flag("out_of_physical_range"), variable=name, destructive=True))
    if fault == "unsupported_unit":
        env["units"][name] = "unknown-unit"
        return _Mutation(_bytes(_refresh_weather(env)), {"variable": name, "unit": "unknown-unit"},
                         _expected(flags=flag("unsupported_unit"), variable=name, destructive=True))
    if fault == "integrity_mismatch":
        env["values"][name] = value + 1  # stale revision/vintage hashes on purpose
        return _Mutation(_bytes(env), {"variable": name, "value_delta": 1, "stale_hash": "revision_hash"},
                         _expected("quarantined", reason="integrity_mismatch", destructive=True))
    raise ValueError(f"unknown fault: {fault}")


# --- Faults shared by both domains ---------------------------------------


def _common_fault(fault: str, record: _Record) -> _Mutation | None:
    if fault == "malformed_payload":
        return _Mutation(record.raw[: max(1, len(record.raw) // 2)], {"variant": "truncated_json"},
                         _expected("quarantined", reason="invalid_json", destructive=True))
    if fault == "duplicate_delivery":
        return _Mutation(None, {"identical_payload": True}, _expected(value_preserved=True))
    if fault == "delayed_delivery":
        return _Mutation(None, {"released_last": True}, _expected(value_preserved=True))
    raise ValueError(f"unknown fault: {fault}")


def plan_mutation(fault: str, record: _Record, seed: int) -> _Mutation | None:
    if record.domain == "pm25":
        return _pm25_fault(fault, record, seed)
    return _weather_fault(fault, record, seed)


# --- Configuration --------------------------------------------------------


def _fraction(value: object, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 1:
        raise ValueError(f"{name} must be between 0 and 1")
    return float(value)


def validate_config(config: Mapping[str, Any]) -> dict[str, Any]:
    """Validate an explicitly enabled paired configuration."""
    if config.get("enabled") is not True:
        raise ValueError("paired quality configuration is not enabled")
    if config.get("schema_version") != CONFIG_SCHEMA_VERSION:
        raise ValueError(f"paired configuration schema_version must be {CONFIG_SCHEMA_VERSION}")
    if config.get("rule_version") not in SUPPORTED_RULE_VERSIONS:
        raise ValueError("unsupported rule_version")
    experiment = config.get("experiment")
    if not isinstance(experiment, Mapping):
        raise ValueError("experiment configuration is required")
    seed = experiment.get("seed")
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    if experiment.get("injector_version", INJECTOR_VERSION) not in INJECTOR_VERSIONS:
        raise ValueError(f"injector_version must be one of {INJECTOR_VERSIONS}")
    profile = experiment.get("profile")
    if profile in PRESET_FRACTIONS:
        fraction = PRESET_FRACTIONS[profile]
        given = experiment.get("selected_input_fraction")
        if given is not None and given != fraction:
            raise ValueError(f"profile {profile} fixes selected_input_fraction to {fraction}")
    elif profile in PROFILES:
        fraction = _fraction(experiment.get("selected_input_fraction", 0), "selected_input_fraction")
    else:
        raise ValueError(f"profile must be one of {PROFILES + tuple(PRESET_FRACTIONS)}")
    faults = list(experiment.get("fault_types") or [])
    unknown = sorted(set(map(str, faults)) - set(ROW_FAULTS))
    if unknown or len(set(faults)) != len(faults):
        raise ValueError("fault_types must be unique known faults: " + ", ".join(unknown))
    scenarios = list(experiment.get("group_scenarios") or [])
    unknown = sorted(set(map(str, scenarios)) - set(GROUP_SCENARIOS))
    if unknown or len(set(scenarios)) != len(scenarios):
        raise ValueError("group_scenarios must be unique known names: " + ", ".join(unknown))
    domains = list(experiment.get("domains") or DOMAINS)
    if not domains or set(domains) - set(DOMAINS) or len(set(domains)) != len(domains):
        raise ValueError(f"domains must be a nonempty subset of {DOMAINS}")
    if profile == "control":
        if faults or scenarios:
            raise ValueError("the control profile takes no faults or group scenarios")
    elif profile == "single-fault":
        if len(faults) != 1:
            raise ValueError("single-fault profile requires exactly one fault type")
    elif len(faults) < 2:
        raise ValueError("mixed profiles require at least two fault types")
    return {
        "rule_version": config["rule_version"],
        "injector_version": INJECTOR_VERSION,
        "seed": seed,
        "profile": profile,
        "fraction": fraction,
        "faults": faults,
        "scenarios": scenarios,
        "group_fraction": _fraction(experiment.get("group_fraction", DEFAULT_GROUP_FRACTION), "group_fraction"),
        "domains": [d for d in DOMAINS if d in domains],
        "warnings": validate_warning_config(config.get("warnings")),
        "code_revision": config.get("code_revision"),
    }


# --- Planning -------------------------------------------------------------


def _records(rows: list[dict[str, Any]]) -> list[_Record]:
    records = []
    for row in rows:
        raw = base64.b64decode(row["payload_base64"])
        key = None if row["key_base64"] is None else base64.b64decode(row["key_base64"])
        records.append(_Record(
            number=row["record_number"], topic=row["original_topic"],
            domain=TOPIC_DOMAINS[row["original_topic"]], key=key, raw=raw,
            sha256=row["payload_sha256"], envelope=json.loads(raw),
        ))
    return records


def _group_key(record: _Record) -> tuple[str, ...]:
    env = record.envelope
    if record.domain == "pm25":
        return ("pm25", env["station_id"], env["sensor_id"],
                timestamp(utc_time(env["period_start"], "period_start")))
    return ("weather", env["location_id"], env["model"],
            timestamp(utc_time(env["valid_time"], "valid_time")))


def _current(records: list[_Record]) -> _Record:
    def order(record: _Record):
        env = record.envelope
        if record.domain == "pm25":
            return (utc_time(env["collected_at"], "c"), env.get("revision_hash", ""), record.number)
        return (utc_time(env["available_at"], "a"), utc_time(env["collected_at"], "c"),
                env.get("revision_hash", ""), record.number)
    return max(records, key=order)


def _has_usable_looking_value(record: _Record) -> bool:
    env = record.envelope
    if record.domain == "pm25":
        return _is_number(env.get("value")) and env["value"] >= 0 and env.get("unit") in _PM25_UNITS
    return any(_is_number(v) for v in env["values"].values())


def _correction(record: _Record) -> tuple[bytes, dict[str, Any], dict[str, Any]]:
    env = json.loads(record.raw)
    if record.domain == "pm25":
        collected = utc_time(env["collected_at"], "collected_at") + _LAG
        env.update(value=None, collected_at=timestamp(collected),
                   ingested_at=timestamp(collected + timedelta(minutes=1)))
        return (_bytes(_refresh_pm25(env)), {"value": None, "collected_at_lag_hours": 1},
                _expected(flags=("missing_value",), destructive=True))
    available = utc_time(env["available_at"], "available_at") + _LAG
    env["values"] = {name: None for name in env["values"]}
    env.update(available_at=timestamp(available), collected_at=timestamp(available),
               ingested_at=timestamp(available + timedelta(minutes=1)))
    flags = tuple(f"{name}:missing_value" for name in env["values"])
    return (_bytes(_refresh_weather(env)), {"values": "all_null", "available_at_lag_hours": 1},
            _expected(flags=flags, destructive=True))


def _plan_groups(records: list[_Record], settings: dict[str, Any]):
    """Return omitted groups, corrected groups and the reserved record numbers."""
    groups: dict[tuple[str, ...], list[_Record]] = {}
    for record in records:
        if record.domain in settings["domains"]:
            groups.setdefault(_group_key(record), []).append(record)
    omitted: dict[tuple[str, ...], list[_Record]] = {}
    corrected: dict[tuple[str, ...], _Record] = {}
    seed = settings["seed"]
    available = sorted(groups)
    for scenario in settings["scenarios"]:
        for domain in settings["domains"]:
            pool = [k for k in available if k[0] == domain and k not in omitted and k not in corrected]
            if scenario == "correction_to_null":
                pool = [k for k in pool if _has_usable_looking_value(_current(groups[k]))]
            pool.sort(key=lambda k: (stable_score(seed, canonical_json(list(k)), scenario), k))
            for key in pool[: min(len(pool), math.floor(settings["group_fraction"] * len(pool) + 0.5))]:
                if scenario == "missing_interval":
                    omitted[key] = groups[key]
                else:
                    corrected[key] = _current(groups[key])
    reserved = {r.number for key in list(omitted) + list(corrected) for r in groups[key]}
    return omitted, corrected, reserved


def _plan_rows(records: list[_Record], settings: dict[str, Any]):
    seed, faults, fraction = settings["seed"], settings["faults"], settings["fraction"]
    plan: dict[int, tuple[str, _Mutation]] = {}
    ineligible: list[dict[str, Any]] = []
    eligible_counts = {fault: {d: 0 for d in settings["domains"]} for fault in faults}
    for fault in faults:
        for record in records:
            if plan_mutation(fault, record, seed) is not None:
                eligible_counts[fault][record.domain] += 1
    if not faults:
        return plan, ineligible, eligible_counts
    if settings["profile"] == "single-fault":
        fault = faults[0]
        pool = [(r, m) for r in records if (m := plan_mutation(fault, r, seed)) is not None]
        pool.sort(key=lambda item: _score(seed, item[0], fault))
        for record, mutation in pool[: math.floor(fraction * len(pool) + 0.5)]:
            plan[record.number] = fault, mutation
        return plan, ineligible, eligible_counts
    pool_records = sorted(records, key=lambda r: _score(seed, r, "select"))
    pointer = 0
    for record in pool_records[: math.floor(fraction * len(pool_records) + 0.5)]:
        for offset in range(len(faults)):
            fault = faults[(pointer + offset) % len(faults)]
            mutation = plan_mutation(fault, record, seed)
            if mutation is not None:
                plan[record.number] = fault, mutation
                pointer = (pointer + offset + 1) % len(faults)
                break
        else:
            ineligible.append({"record_number": record.number, "domain": record.domain,
                               "faults_tried": list(faults)})
    return plan, ineligible, eligible_counts


def _comparison_id(settings: dict[str, Any], snapshot_id: str) -> str:
    return "pc-" + digest([
        snapshot_id, settings["seed"], settings["profile"], settings["faults"],
        settings["fraction"], settings["scenarios"], settings["group_fraction"],
        settings["domains"], settings["rule_version"], settings["injector_version"],
    ])[:16]


# --- Build ----------------------------------------------------------------


def build_paired(snapshot_dir: Path, output_dir: Path, *, config: Mapping[str, Any],
                 expected_snapshot_id: str | None = None) -> dict[str, Any]:
    """Write the normal/noisy runs and the evaluator manifest into a new directory."""
    settings = validate_config(config)
    manifest_in, rows = load_snapshot(snapshot_dir, expected_snapshot_id=expected_snapshot_id)
    snapshot_id = manifest_in["snapshot_id"]
    records = [r for r in _records(rows) if r.domain in settings["domains"]]
    comparison_id = _comparison_id(settings, snapshot_id)
    run_ids = {mode: f"{comparison_id}-{mode}" for mode in MODE_TOPICS}

    def ref(record: _Record) -> dict[str, Any]:
        return {"snapshot_sha256": snapshot_id, "record_number": record.number}

    def delivery_id(mode: str, record: _Record, role: str) -> str:
        return f"{run_ids[mode]}:r{record.number}" + ("" if role == "primary" else f":{role}")

    # Normal: every payload unchanged, in snapshot order.
    normal = []
    for record in records:
        normal.append({"delivery_id": delivery_id("normal", record, "primary"),
                       "record": record, "payload": record.raw})

    omitted, corrected, reserved = _plan_groups(records, settings)
    plan, ineligible, eligible_counts = _plan_rows(
        [r for r in records if r.number not in reserved], settings)
    omitted_numbers = {r.number for rows_ in omitted.values() for r in rows_}
    correcting = {record.number for record in corrected.values()}

    main, delayed, corrections = [], [], []
    for record in records:
        if record.number in omitted_numbers:
            continue
        fault, mutation = plan.get(record.number, (None, None))
        payload = record.raw if mutation is None or mutation.payload is None else mutation.payload
        entry = {
            "delivery_id": delivery_id("noisy", record, "primary"),
            "record": record,
            "payload": payload,
            "role": "control" if fault is None else "faulted",
            "fault": fault,
            "mutation": None if mutation is None else mutation.params,
            "duplicate_of": None,
            "expected": None if mutation is None else mutation.expected,
        }
        (delayed if fault == "delayed_delivery" else main).append(entry)
        if fault == "duplicate_delivery":
            main.append({**entry, "delivery_id": delivery_id("noisy", record, "duplicate"),
                         "role": "duplicate", "duplicate_of": entry["delivery_id"]})
        if record.number in correcting:
            payload, params, expected = _correction(record)
            corrections.append({
                **entry, "delivery_id": delivery_id("noisy", record, "correction"),
                "payload": payload, "role": "correction", "fault": "correction_to_null",
                "mutation": params, "expected": {**expected, "supersedes": entry["delivery_id"]},
            })
    noisy = main + delayed + corrections

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=False)
    replay_hashes = {}
    for mode, entries in (("normal", normal), ("noisy", noisy)):
        (output_dir / mode).mkdir()
        lines = []
        for index, entry in enumerate(entries):
            record = entry["record"]
            wrapper = build_wrapper_v2(
                comparison_id=comparison_id, run_id=run_ids[mode], mode=mode,
                delivery_id=entry["delivery_id"], original_topic=record.topic,
                original_key=record.key, source_record_ref=ref(record),
                payload=entry["payload"], scheduled_release_index=index,
            )
            lines.append(canonical_json(wrapper).encode() + b"\n")
        data = b"".join(lines)
        (output_dir / mode / REPLAY_FILE).write_bytes(data)
        replay_hashes[mode] = {"sha256": hashlib.sha256(data).hexdigest(), "deliveries": len(entries)}

    runs = {
        mode: {"run_id": run_ids[mode], "topic": MODE_TOPICS[mode], "replay": replay_hashes[mode]}
        for mode in MODE_TOPICS
    }
    run_info = {
        "schema_version": RUN_SCHEMA_VERSION,
        "comparison_id": comparison_id,
        "rule_version": settings["rule_version"],
        "snapshot_id": snapshot_id,
        "warnings": settings["warnings"],
        "runs": runs,
    }
    (output_dir / RUN_FILE).write_bytes((canonical_json(run_info) + "\n").encode())

    fault_counts: dict[str, dict[str, int]] = {}
    for entry in noisy:
        if entry["fault"] and entry["role"] != "duplicate":
            counts = fault_counts.setdefault(entry["fault"], {d: 0 for d in settings["domains"]})
            counts[entry["record"].domain] += 1
    manifest = {
        "schema_version": MANIFEST_V2_SCHEMA_VERSION,
        "comparison_id": comparison_id,
        "injector_version": settings["injector_version"],
        "rule_version": settings["rule_version"],
        "seed": settings["seed"],
        "profile": settings["profile"],
        "selected_input_fraction": settings["fraction"],
        "fault_types": settings["faults"],
        "group_scenarios": settings["scenarios"],
        "group_fraction": settings["group_fraction"],
        "domains": settings["domains"],
        "code_revision": settings["code_revision"],
        "snapshot": {"snapshot_id": snapshot_id, "record_counts": manifest_in["record_counts"]},
        "runs": runs,
        "input_record_count": len(records),
        "eligible_counts": eligible_counts,
        "fault_counts": fault_counts,
        "selected_record_count": len(plan),
        "effective_corrupted_fraction": None if not records else
            sum(1 for e in noisy if e["fault"] not in (None, "duplicate_delivery", "delayed_delivery")
                and e["role"] != "duplicate") / len(records),
        "ineligible_selected": ineligible,
        "omitted_groups": [
            {"group": list(key), "record_numbers": sorted(r.number for r in rows_)}
            for key, rows_ in sorted(omitted.items())
        ],
        "corrected_groups": [
            {"group": list(key), "record_number": record.number}
            for key, record in sorted(corrected.items())
        ],
        "normal_deliveries": [
            {"delivery_id": e["delivery_id"], "record_number": e["record"].number,
             "domain": e["record"].domain}
            for e in normal
        ],
        "deliveries": [
            {
                "delivery_id": e["delivery_id"],
                "release_index": index,
                "role": e["role"],
                "record_number": e["record"].number,
                "domain": e["record"].domain,
                "fault": e["fault"],
                "mutation": e["mutation"],
                "original_sha256": e["record"].sha256,
                "emitted_sha256": hashlib.sha256(e["payload"]).hexdigest(),
                "duplicate_of": e["duplicate_of"],
                "expected": e["expected"],
            }
            for index, e in enumerate(noisy)
        ],
    }
    (output_dir / EVALUATOR_DIR).mkdir()
    (output_dir / EVALUATOR_DIR / MANIFEST_FILE).write_bytes(
        (json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode())
    return {
        "comparison_id": comparison_id,
        "runs": runs,
        "fault_counts": fault_counts,
        "omitted_groups": len(omitted),
        "corrected_groups": len(corrected),
        "ineligible_selected": len(ineligible),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build", help="write normal/noisy replays and the evaluator manifest")
    build.add_argument("--config", type=Path, required=True)
    build.add_argument("--snapshot", type=Path, required=True, help="frozen multisource snapshot directory")
    build.add_argument("--snapshot-id", help="trusted snapshot ID to pin")
    build.add_argument("--output-dir", type=Path, required=True, help="new directory")
    process = commands.add_parser("process", help="decide one run without reading the manifest")
    process.add_argument("--run-dir", type=Path, required=True)
    process.add_argument("--mode", choices=tuple(MODE_TOPICS), required=True)
    evaluate = commands.add_parser("evaluate", help="grade both processed runs against the manifest")
    evaluate.add_argument("--run-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "build":
            config = json.loads(args.config.read_text(encoding="utf-8"))
            summary = build_paired(args.snapshot, args.output_dir, config=config,
                                   expected_snapshot_id=args.snapshot_id)
        elif args.command == "process":
            from streaming.quality.paired_run import process_run, save_results

            results = process_run(args.run_dir, mode=args.mode)
            save_results(results, args.run_dir / args.mode / "results.json")
            summary = {"mode": args.mode, "decisions": len(results["decisions"]),
                       "warnings": results["warnings"]["counts"]}
        else:
            from streaming.quality_paired_evaluation import evaluate_run_dir

            report = evaluate_run_dir(args.run_dir)
            summary = {"report": str(args.run_dir / EVALUATOR_DIR / "evaluation.json"),
                       "checks": report["checks"]}
    except (OSError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    print(json.dumps(summary, indent=2, sort_keys=True, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
