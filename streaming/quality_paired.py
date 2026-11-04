"""Paired normal/noisy multisource experiment builder (P2.1–P2.5).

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
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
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
INJECTOR_VERSION = "injector-v3-multisource"  # default when a config names no version
INJECTOR_V4_VERSION = "injector-v4-multisource"
INJECTOR_VERSIONS = (INJECTOR_VERSION, INJECTOR_V4_VERSION)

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
WARNING_SCENARIOS = ("spike", "flatline")
SCENARIOS_BY_VERSION = {
    INJECTOR_VERSION: GROUP_SCENARIOS,
    INJECTOR_V4_VERSION: GROUP_SCENARIOS + WARNING_SCENARIOS,
}
PROFILES = ("control", "single-fault", "mixed")
# Selected-input presets for the mixed profile; not real-world noise estimates.
PRESET_FRACTIONS = {"mixed-5": 0.05, "mixed-15": 0.15, "mixed-30": 0.30}
DEFAULT_GROUP_FRACTION = 0.1

RUN_FILE = "run.json"
REPLAY_FILE = "replay.jsonl"
MANIFEST_FILE = "manifest.json"
EVALUATOR_DIR = "evaluator"

_OFFSET = timezone(timedelta(hours=7))
_HOUR = timedelta(hours=1)
_LAG = _HOUR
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
# (low, high) boundary proposals for bounded canonical weather variables.
_WEATHER_BOUNDS: dict[str, tuple[float | None, float | None]] = {
    "temperature_2m": (-273.15, None),
    "relative_humidity_2m": (0.0, 100.0),
    "surface_pressure": (1e-6, None),
    "wind_speed_10m": (0.0, None),
    "wind_direction_10m": (0.0, 359.0),
    "precipitation": (0.0, None),
}
_PM25_BOUNDS: tuple[float | None, float | None] = (0.0, None)
_SPIKE_EPS = 1e-6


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
    usable_preserved: bool | None = None,
    expected_warning: str | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "disposition": disposition,
        "reason": reason,
        "added_quality_flags": sorted(flags),
        "added_repair_actions": sorted(actions),
        "variable": variable,
        "value_preserved": value_preserved,
        "destructive": destructive,
    }
    if usable_preserved is not None:
        result["usable_preserved"] = usable_preserved
    if expected_warning is not None:
        result["expected_warning"] = expected_warning
    return result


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
    injector_version = experiment.get("injector_version", INJECTOR_VERSION)
    if injector_version not in INJECTOR_VERSIONS:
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
    allowed_scenarios = SCENARIOS_BY_VERSION[injector_version]
    unknown = sorted(set(map(str, scenarios)) - set(allowed_scenarios))
    if unknown or len(set(scenarios)) != len(scenarios):
        raise ValueError(
            f"group_scenarios for {injector_version} must be unique known names: " + ", ".join(unknown)
        )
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
        "injector_version": injector_version,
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


@dataclass(frozen=True)
class _SeriesPoint:
    group_key: tuple[str, ...]
    record: _Record
    time: datetime
    available: datetime
    value: float | None
    raw_value: int | float | None
    can_mutate: bool
    ambiguous: bool


@dataclass(frozen=True)
class _WarningCandidate:
    scenario: str
    domain: str
    series_key: tuple[Any, ...]
    variable: str | None
    target: _SeriesPoint
    mutate: tuple[tuple[tuple[str, ...], _Record, int | float], ...]
    context_keys: frozenset[tuple[str, ...]]
    params: dict[str, Any]


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return float(ordered[middle])
    return (ordered[middle - 1] + ordered[middle]) / 2


def _robust_scale(history: list[float], min_scale: float) -> tuple[float, float]:
    median = _median(history)
    mad = _median([abs(v - median) for v in history])
    return median, max(1.4826 * mad, float(min_scale))


def _valid_canonical(domain: str, variable: str | None, value: float) -> bool:
    if not math.isfinite(value):
        return False
    if domain == "pm25":
        return value >= 0.0
    if variable == "surface_pressure":
        return value > 0.0
    if variable == "wind_direction_10m":
        return 0.0 <= value < 360.0
    low, high = _WEATHER_BOUNDS[variable]  # type: ignore[index]
    return (low is None or value >= low) and (high is None or value <= high)


def _spike_value(
    domain: str, variable: str | None, original: float, median: float, scale: float, threshold: float,
) -> float | None:
    bounds = _PM25_BOUNDS if domain == "pm25" else _WEATHER_BOUNDS[variable]  # type: ignore[index]
    step = scale * (threshold + 1.0)
    proposals = [median + step, median - step]
    if bounds[1] is not None:
        proposals.append(bounds[1])
    if bounds[0] is not None:
        proposals.append(bounds[0])
    for raw in proposals:
        for candidate in (round(float(raw), 6), float(raw)):
            if (
                _valid_canonical(domain, variable, candidate)
                and candidate != original
                and abs(candidate - median) / scale > threshold + _SPIKE_EPS
            ):
                return candidate
    return None


def _has_unique_winner_timestamp(record: _Record, group: list[_Record]) -> bool:
    if len(group) <= 1:
        return True
    field = "collected_at" if record.domain == "pm25" else "available_at"
    winner_ts = utc_time(record.envelope[field], field)
    return all(
        utc_time(other.envelope[field], field) < winner_ts
        for other in group if other.number != record.number
    )


def _set_series_value(record: _Record, variable: str | None, value: int | float) -> bytes:
    env = json.loads(record.raw)
    if record.domain == "pm25":
        env["value"] = value
        return _bytes(_refresh_pm25(env))
    env["values"][variable] = value
    return _bytes(_refresh_weather(env))


def _extract_series(
    groups: Mapping[tuple[str, ...], list[_Record]], keys: list[tuple[str, ...]],
) -> dict[tuple[Any, ...], list[_SeriesPoint]]:
    series: dict[tuple[Any, ...], list[_SeriesPoint]] = defaultdict(list)
    for key in keys:
        group = groups[key]
        rec = _current(group)
        env = rec.envelope
        unique_ts = _has_unique_winner_timestamp(rec, group)
        if rec.domain == "pm25":
            if env.get("pollutant") != "pm25" or env.get("source_flags"):
                continue
            start = utc_time(env["period_start"], "period_start")
            end = utc_time(env["period_end"], "period_end")
            if end - start != _HOUR or (start.minute, start.second, start.microsecond) != (0, 0, 0):
                continue
            raw_val, unit = env.get("value"), env.get("unit")
            if raw_val is None or (isinstance(raw_val, (int, float)) and not isinstance(raw_val, bool)
                                   and (not math.isfinite(raw_val) or raw_val < 0)):
                continue
            avail = utc_time(env["collected_at"], "collected_at")
            skey = ("pm25", env["station_id"], env["sensor_id"], None)
            if _is_number(raw_val) and unit in _PM25_UNITS:
                series[skey].append(_SeriesPoint(key, rec, start, avail, float(raw_val), raw_val, unique_ts, False))
            else:
                series[skey].append(_SeriesPoint(key, rec, start, avail, None, None, False, True))
        else:
            valid = utc_time(env["valid_time"], "valid_time")
            avail = utc_time(env["available_at"], "available_at")
            if (valid.minute, valid.second, valid.microsecond) != (0, 0, 0):
                continue
            values, units = env["values"], env["units"]
            for name, canonical_unit in sorted(_WEATHER_CANONICAL.items()):
                if name not in values or values[name] is None:
                    continue
                raw_val, unit = values[name], units.get(name)
                skey = ("weather", env["location_id"], env["model"], name)
                if unit == canonical_unit and _is_number(raw_val):
                    numeric = float(raw_val)
                    if name == "wind_direction_10m" and numeric == 360.0:
                        series[skey].append(_SeriesPoint(key, rec, valid, avail, 0.0, raw_val, False, False))
                    elif _valid_canonical("weather", name, numeric):
                        series[skey].append(_SeriesPoint(key, rec, valid, avail, numeric, raw_val, unique_ts, False))
                else:
                    series[skey].append(_SeriesPoint(key, rec, valid, avail, None, None, False, True))
    for points in series.values():
        points.sort(key=lambda p: (p.time, p.available))
    return series


def _warning_candidates(
    series: Mapping[tuple[Any, ...], list[_SeriesPoint]],
    scenario: str,
    domain: str,
    wcfg: Mapping[str, Any],
) -> list[_WarningCandidate]:
    window = wcfg["window"]
    min_history = wcfg["min_history"]
    lookback = timedelta(hours=wcfg["max_lookback_hours"])
    threshold = wcfg["spike_threshold"]
    min_scale = wcfg["min_scale"]
    flat_len = wcfg["flatline_length"]
    flat_tol = wcfg["flatline_tolerance"]
    exempt = set(wcfg["flatline_exempt_variables"])
    if scenario == "flatline" and (window < flat_len - 1 or flat_len - 1 > wcfg["max_lookback_hours"]):
        return []
    candidates: list[_WarningCandidate] = []
    for skey in sorted(series, key=lambda k: tuple("" if part is None else part for part in k)):
        if skey[0] != domain:
            continue
        variable = skey[3]
        if scenario == "flatline" and variable in exempt:
            continue
        points = series[skey]
        for idx, target in enumerate(points):
            if target.ambiguous or target.value is None or target.raw_value is None:
                continue
            in_lookback = [
                q for q in points[:idx]
                if q.time < target.time and q.available <= target.available and target.time - q.time <= lookback
            ]
            if any(q.ambiguous for q in in_lookback):
                continue
            prior = in_lookback[-window:]
            if len(prior) < min_history:
                continue
            if scenario == "spike":
                if not target.can_mutate:
                    continue
                history = [q.value for q in prior if q.value is not None]
                median, scale = _robust_scale(history, min_scale)
                if abs(target.value - median) / scale > threshold:
                    continue  # already a spike in the baseline
                new_value = _spike_value(domain, variable, target.value, median, scale, threshold)
                if new_value is None:
                    continue
                candidates.append(_WarningCandidate(
                    scenario="spike", domain=domain, series_key=skey, variable=variable, target=target,
                    mutate=((target.group_key, target.record, new_value),),
                    context_keys=frozenset(q.group_key for q in prior),
                    params={
                        **({"variable": variable} if variable is not None else {}),
                        "original_value": target.raw_value,
                        "spike_value": new_value,
                        "prior_median": median,
                        "prior_scale": scale,
                        "prior_count": len(prior),
                    },
                ))
            else:
                if len(prior) < flat_len - 1:
                    continue
                run = prior[-(flat_len - 1):] + [target]
                if any(
                    later.time - earlier.time != _HOUR
                    for earlier, later in zip(run, run[1:])
                ):
                    continue
                anchor_pt = run[0]
                if not anchor_pt.can_mutate or anchor_pt.value is None or anchor_pt.raw_value is None:
                    continue
                anchor = anchor_pt.raw_value
                anchor_val = anchor_pt.value
                if all(q.value is not None and abs(q.value - anchor_val) <= flat_tol for q in run[1:]):
                    continue  # already flat in the baseline
                to_mutate = [q for q in run[1:] if q.value != anchor_val]
                if not to_mutate or any(not q.can_mutate for q in to_mutate):
                    continue
                mutate_set = {q.group_key for q in to_mutate}
                post_history = [anchor_val if q.group_key in mutate_set else float(q.value) for q in prior]  # type: ignore[arg-type]
                median, scale = _robust_scale(post_history, min_scale)
                if abs(anchor_val - median) / scale > threshold:
                    continue  # spike precedence would override the flatline status
                candidates.append(_WarningCandidate(
                    scenario="flatline", domain=domain, series_key=skey, variable=variable, target=target,
                    mutate=tuple((q.group_key, q.record, anchor) for q in to_mutate),
                    context_keys=frozenset(q.group_key for q in prior if q.group_key not in mutate_set),
                    params={
                        **({"variable": variable} if variable is not None else {}),
                        "anchor_value": anchor,
                        "flatline_length": flat_len,
                        "mutated_count": len(to_mutate),
                    },
                ))
    return candidates


def _plan_groups(records: list[_Record], settings: dict[str, Any]):
    """Return omitted groups, corrected groups, warning candidates, their mutations and reserved record numbers."""
    groups: dict[tuple[str, ...], list[_Record]] = {}
    for record in records:
        if record.domain in settings["domains"]:
            groups.setdefault(_group_key(record), []).append(record)
    omitted: dict[tuple[str, ...], list[_Record]] = {}
    corrected: dict[tuple[str, ...], _Record] = {}
    seed = settings["seed"]
    available = sorted(groups)
    destructive = [s for s in settings["scenarios"] if s in GROUP_SCENARIOS]
    advisory = [s for s in settings["scenarios"] if s in WARNING_SCENARIOS]
    for scenario in destructive:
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
    mutated_keys: set[tuple[str, ...]] = set(omitted) | set(corrected)
    protected_keys: set[tuple[str, ...]] = set(mutated_keys)
    selected_warnings: list[_WarningCandidate] = []
    warning_mutations: dict[int, tuple[str, _Mutation]] = {}
    if advisory:
        surviving = [k for k in available if k not in mutated_keys]
        series = _extract_series(groups, surviving)
        for scenario in advisory:
            for domain in settings["domains"]:
                candidates = _warning_candidates(series, scenario, domain, settings["warnings"])
                distinct_targets = len({c.target.group_key for c in candidates})
                quota = math.floor(settings["group_fraction"] * distinct_targets + 0.5)
                if quota <= 0 or not candidates:
                    continue
                candidates.sort(key=lambda c: (
                    stable_score(seed, canonical_json([*c.series_key, c.target.record.number]), scenario),
                    tuple("" if part is None else part for part in c.series_key),
                    c.target.record.number,
                ))
                chosen = 0
                for candidate in candidates:
                    if chosen >= quota:
                        break
                    m_keys = frozenset(k for k, _, _ in candidate.mutate)
                    r_keys = candidate.context_keys | (
                        frozenset() if candidate.target.group_key in m_keys else frozenset({candidate.target.group_key})
                    )
                    if not m_keys.isdisjoint(protected_keys) or not r_keys.isdisjoint(mutated_keys):
                        continue
                    mutated_keys |= m_keys
                    protected_keys |= m_keys | r_keys
                    selected_warnings.append(candidate)
                    for gkey, rec, new_val in candidate.mutate:
                        is_target = gkey == candidate.target.group_key
                        warning_mutations[rec.number] = (
                            scenario,
                            _Mutation(
                                _set_series_value(rec, candidate.variable, new_val),
                                {**candidate.params, "value": new_val},
                                _expected(
                                    variable=candidate.variable,
                                    value_preserved=False,
                                    destructive=False,
                                    usable_preserved=True,
                                    expected_warning=scenario if is_target else None,
                                ),
                            ),
                        )
                    chosen += 1
    reserved = {r.number for key in protected_keys for r in groups[key]}
    return omitted, corrected, selected_warnings, warning_mutations, reserved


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
    material: list[Any] = [
        snapshot_id, settings["seed"], settings["profile"], settings["faults"],
        settings["fraction"], settings["scenarios"], settings["group_fraction"],
        settings["domains"], settings["rule_version"], settings["injector_version"],
    ]
    if any(s in WARNING_SCENARIOS for s in settings["scenarios"]):
        material.append(settings["warnings"])
    return "pc-" + digest(material)[:16]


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

    omitted, corrected, selected_warnings, warning_mutations, reserved = _plan_groups(records, settings)
    plan, ineligible, eligible_counts = _plan_rows(
        [r for r in records if r.number not in reserved], settings)
    omitted_numbers = {r.number for rows_ in omitted.values() for r in rows_}
    correcting = {record.number for record in corrected.values()}

    main, delayed, corrections = [], [], []
    for record in records:
        if record.number in omitted_numbers:
            continue
        fault, mutation = warning_mutations.get(record.number) or plan.get(record.number, (None, None))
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
    if settings["injector_version"] == INJECTOR_V4_VERSION:
        manifest["warning_scenarios"] = [
            {
                "scenario": c.scenario,
                "domain": c.domain,
                "variable": c.variable,
                "target_delivery_id": delivery_id("noisy", c.target.record, "primary"),
                "target_record_number": c.target.record.number,
                "mutated_delivery_ids": [
                    delivery_id("noisy", rec, "primary") for _, rec, _ in sorted(c.mutate, key=lambda x: x[1].number)
                ],
                "mutated_record_numbers": sorted(rec.number for _, rec, _ in c.mutate),
                "expected_warning": c.scenario,
                "params": c.params,
            }
            for c in selected_warnings
        ]
    (output_dir / EVALUATOR_DIR).mkdir()
    (output_dir / EVALUATOR_DIR / MANIFEST_FILE).write_bytes(
        (json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode())
    summary: dict[str, Any] = {
        "comparison_id": comparison_id,
        "runs": runs,
        "fault_counts": fault_counts,
        "omitted_groups": len(omitted),
        "corrected_groups": len(corrected),
        "ineligible_selected": len(ineligible),
    }
    if settings["injector_version"] == INJECTOR_V4_VERSION:
        summary["warning_scenarios"] = len(selected_warnings)
    return summary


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
