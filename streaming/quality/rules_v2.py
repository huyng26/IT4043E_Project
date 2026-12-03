"""rules-v2: one shared PM2.5 + weather preprocessing policy (P2.2).

PM2.5 semantics are exactly rules-v1 (``streaming.quality.rules``), re-expressed
as a decision v2; rules-v1 itself is not changed and stays reproducible.

Weather vintages are decided per variable. The record must have a trustworthy
identity (source, location, model, hourly valid time), aware chronology
``available_at <= collected_at <= ingested_at`` and matching claimed hashes; if
any of that fails the whole delivery is quarantined. Otherwise every variable is
judged on its own, so a bad humidity value never hides a valid temperature.

Allowed representation repairs (each recorded as lineage):

* strict JSON-number strings (``numeric_string_parsed``);
* equivalent UTC offsets (``timestamp_normalized_to_utc``);
* the explicit unit aliases/conversions in ``WEATHER_UNITS``
  (``unit_alias_normalized`` / ``unit_converted_to_canonical``);
* wind direction exactly 360 → 0 (``wind_direction_360_normalized``).

Units are never guessed from magnitudes, values are never clamped, null is not
zero and booleans are not numbers. Nothing here reads a manifest or the network.
"""

import json
import math
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
from typing import Any

from models import digest, timestamp, utc_time
from streaming.quality.contracts import sha256_hex
from streaming.quality.contracts_v2 import (
    TOPIC_DOMAINS,
    accepted_decision_v2,
    quarantined_decision_v2,
)
from streaming.quality.rules import _JSON_NUMBER, _STRING_NUMBER_PADDING
from streaming.quality.rules import RULE_VERSION as RULE_VERSION_V1
from streaming.quality.rules import evaluate_payload as evaluate_payload_v1

RULE_VERSION = "rules-v2"
SUPPORTED_RULE_VERSIONS = frozenset({RULE_VERSION})


def _identity(x: float) -> float:
    return x


# variable -> (canonical unit, {received unit: (action or None, conversion)},
#              physical validity on the canonical value)
WEATHER_UNITS: dict[str, tuple[str, dict[str, tuple[str | None, Callable[[float], float]]],
                               Callable[[float], bool]]] = {
    "temperature_2m": (
        "°C",
        {
            "°C": (None, _identity),
            "degC": ("unit_alias_normalized", _identity),
            "°F": ("unit_converted_to_canonical", lambda x: (x - 32) * 5 / 9),
            "K": ("unit_converted_to_canonical", lambda x: x - 273.15),
        },
        lambda c: c >= -273.15,
    ),
    "relative_humidity_2m": (
        "%",
        {
            "%": (None, _identity),
            "fraction": ("unit_converted_to_canonical", lambda x: x * 100),
        },
        lambda c: 0 <= c <= 100,
    ),
    "surface_pressure": (
        "hPa",
        {
            "hPa": (None, _identity),
            "Pa": ("unit_converted_to_canonical", lambda x: x / 100),
            "kPa": ("unit_converted_to_canonical", lambda x: x * 10),
        },
        lambda c: c > 0,
    ),
    "wind_speed_10m": (
        "m/s",
        {
            "m/s": (None, _identity),
            "km/h": ("unit_converted_to_canonical", lambda x: x / 3.6),
        },
        lambda c: c >= 0,
    ),
    "wind_direction_10m": (
        "°",
        {
            "°": (None, _identity),
            "deg": ("unit_alias_normalized", _identity),
            "degrees": ("unit_alias_normalized", _identity),
        },
        lambda c: 0 <= c <= 360,
    ),
    "precipitation": (
        "mm",
        {
            "mm": (None, _identity),
            "cm": ("unit_converted_to_canonical", lambda x: x * 10),
        },
        lambda c: c >= 0,
    ),
}

_WEATHER_REQUIRED = (
    "schema_version",
    "source",
    "location_id",
    "model",
    "valid_time",
    "available_at",
    "collected_at",
    "ingested_at",
    "values",
    "units",
    "provider_payload",
)
_WEATHER_TIMES = ("valid_time", "available_at", "collected_at", "ingested_at")


class _Quarantine(Exception):
    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


def _reject_constant(value: str) -> None:
    raise ValueError(f"nonstandard JSON number: {value}")


def evaluate_payload_v2(
    payload: bytes, *, source_topic: str, rule_version: str = RULE_VERSION
) -> dict[str, object]:
    """Decide one received payload from either source domain."""
    if source_topic not in TOPIC_DOMAINS:
        raise ValueError(f"unsupported source topic: {source_topic}")
    if rule_version not in SUPPORTED_RULE_VERSIONS:
        raise ValueError(f"unsupported rule version: {rule_version}")
    if not isinstance(payload, (bytes, bytearray)):
        raise TypeError("payload must be bytes")
    payload = bytes(payload)
    if TOPIC_DOMAINS[source_topic] == "pm25":
        return _pm25(payload, rule_version)
    received = sha256_hex(payload)
    try:
        return _weather(payload, received, rule_version)
    except _Quarantine as quarantine:
        return quarantined_decision_v2(
            rule_version=rule_version,
            domain="weather",
            received_sha256=received,
            reason=quarantine.reason,
            detail=quarantine.detail,
        )


# --- PM2.5: rules-v1 semantics -------------------------------------------


def _pm25(payload: bytes, rule_version: str) -> dict[str, object]:
    v1 = evaluate_payload_v1(
        payload, source_topic="air_quality_raw", rule_version=RULE_VERSION_V1
    )
    if v1["disposition"] == "quarantined":
        return quarantined_decision_v2(
            rule_version=rule_version,
            domain="pm25",
            received_sha256=str(v1["received_sha256"]),
            reason=str(v1["reason"]),
            detail=str(v1["detail"]),
        )
    return accepted_decision_v2(
        rule_version=rule_version,
        domain="pm25",
        received_sha256=str(v1["received_sha256"]),
        identity={
            "event_id": v1["event_id"],
            "revision_hash": v1["revision_hash"],
            "station_id": v1["station_id"],
            "sensor_id": v1["sensor_id"],
            "period_start": v1["period_start"],
            "period_end": v1["period_end"],
        },
        timestamps={"collected_at": v1["collected_at"], "ingested_at": v1["ingested_at"]},
        pm25={
            "received_value": v1["received_value"],
            "received_unit": v1["received_unit"],
            "value_ug_m3": v1["value_ug_m3"],
            "claimed_revision_hash": v1["claimed_revision_hash"],
        },
        quality_flags=list(v1["quality_flags"]),  # type: ignore[arg-type]
        repair_actions=list(v1["repair_actions"]),  # type: ignore[arg-type]
    )


# --- Weather --------------------------------------------------------------


def _parse_number(value: Any) -> tuple[Any, bool, str | None]:
    """Return ``(value, repaired, flag)``; an unparseable value keeps its raw form."""
    if value is None:
        return None, False, "missing_value"
    if isinstance(value, str):
        text = value.strip(_STRING_NUMBER_PADDING)
        if _JSON_NUMBER.fullmatch(text) is None:
            return value, False, "unparseable_value"
        try:
            number = json.loads(text)
        except ValueError:
            return value, False, "unparseable_value"
        repaired = True
    elif type(value) in (int, float):
        number, repaired = value, False
    else:  # bool, list, object
        return value, False, "unparseable_value"
    try:
        finite = math.isfinite(number)
    except OverflowError:
        finite = False
    if not finite:
        return value, False, "unparseable_value"
    return number, repaired, None


def _variable(name: str, raw_value: Any, unit: Any) -> tuple[Any, dict[str, object]]:
    """Return ``(value used in the revision hash, variable decision)``."""
    value, repaired, flag = _parse_number(raw_value)
    flags: list[str] = []
    actions: list[str] = ["numeric_string_parsed"] if repaired else []
    canonical: float | int | None = None
    spec = WEATHER_UNITS.get(name)
    canonical_unit = None if spec is None else spec[0]
    if flag:
        flags.append(flag)
    if spec is None:
        flags.append("unsupported_variable")
    elif not isinstance(unit, str) or unit not in spec[1]:
        flags.append("unsupported_unit")
    elif flag is None:
        action, convert = spec[1][unit]
        converted = convert(value)
        if not math.isfinite(converted):
            flags.append("out_of_physical_range")
        elif not spec[2](converted):
            flags.append("out_of_physical_range")
        else:
            canonical = converted
            if action:
                actions.append(action)
            if name == "wind_direction_10m" and canonical == 360:
                canonical = 0
                actions.append("wind_direction_360_normalized")
    return value, {
        "received_value": raw_value,
        "received_unit": unit,
        "canonical_value": canonical if not flags else None,
        "canonical_unit": canonical_unit,
        "quality_flags": flags,
        "repair_actions": actions,
        "usable": not flags,
    }


def _aware(raw: Mapping[str, Any], field: str) -> tuple[datetime, bool]:
    text = raw[field]
    if not isinstance(text, str):
        raise _Quarantine("invalid_envelope", f"{field} must be an ISO timestamp")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as error:
        raise _Quarantine("invalid_envelope", f"{field} must be an ISO timestamp") from error
    if parsed.tzinfo is None:
        raise _Quarantine("missing_timezone", f"{field} must include a timezone")
    instant = utc_time(text, field)
    return instant, timestamp(instant) != text


def weather_hashes(
    *, location_id: str, model: str, valid_time: str, available_at: str,
    values: Mapping[str, Any], units: Mapping[str, Any], provider_payload: Any,
) -> tuple[str, str, str]:
    """Event, revision and vintage hashes, as ``validate_weather`` derives them."""
    identity = {
        "source": "open-meteo",
        "location_id": location_id,
        "valid_time": valid_time,
        "model": model,
    }
    revision = digest(
        {"values": dict(values), "units": dict(units), "provider_payload": provider_payload}
    )
    vintage = digest({**identity, "available_at": available_at, "revision_hash": revision})
    return digest(identity), revision, vintage


def _weather(payload: bytes, received: str, rule_version: str) -> dict[str, object]:
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError as error:
        raise _Quarantine("invalid_utf8", str(error)) from error
    try:
        raw = json.loads(text, parse_constant=_reject_constant)
    except (ValueError, RecursionError) as error:
        raise _Quarantine("invalid_json", str(error)) from error
    if not isinstance(raw, dict):
        raise _Quarantine("not_an_object", "event must be a JSON object")
    if raw.get("status") == "rejected":
        raise _Quarantine("collector_rejected", str(raw.get("error", "invalid source data")))
    missing = [name for name in _WEATHER_REQUIRED if name not in raw]
    if missing:
        raise _Quarantine("missing_required_field", "missing required fields: " + ", ".join(missing))
    if raw["schema_version"] != 1 or type(raw["schema_version"]) is not int:
        raise _Quarantine("invalid_envelope", "schema_version must be 1")
    if raw["source"] != "open-meteo":
        raise _Quarantine("invalid_envelope", "weather source must be open-meteo")
    for field in ("location_id", "model"):
        if not isinstance(raw[field], str) or not raw[field].strip():
            raise _Quarantine("invalid_envelope", f"{field} must be a nonempty string")
    times = {field: _aware(raw, field) for field in _WEATHER_TIMES}
    valid, available = times["valid_time"][0], times["available_at"][0]
    collected, ingested = times["collected_at"][0], times["ingested_at"][0]
    if valid.minute or valid.second or valid.microsecond:
        raise _Quarantine("invalid_envelope", "valid_time must be on the hour")
    if not available <= collected <= ingested:
        raise _Quarantine("invalid_envelope", "require available_at <= collected_at <= ingested_at")
    issue_time = raw.get("issue_time")
    if issue_time is not None:
        issue_time = timestamp(_aware(raw, "issue_time")[0])
    values, units = raw["values"], raw["units"]
    if not isinstance(values, dict) or not values or not isinstance(units, dict):
        raise _Quarantine("invalid_envelope", "weather values and units must be objects")
    if set(values) != set(units):
        raise _Quarantine("invalid_envelope", "every weather variable needs exactly one unit")
    if not isinstance(raw["provider_payload"], dict):
        raise _Quarantine("invalid_envelope", "provider_payload must be an object")

    hashed_values: dict[str, Any] = {}
    variables: dict[str, dict[str, object]] = {}
    for name in sorted(values):
        hashed_values[name], variables[name] = _variable(name, values[name], units[name])

    valid_text, available_text = timestamp(valid), timestamp(available)
    event_id, revision, vintage = weather_hashes(
        location_id=raw["location_id"], model=raw["model"], valid_time=valid_text,
        available_at=available_text, values=hashed_values, units=units,
        provider_payload=raw["provider_payload"],
    )
    claims = {name: raw.get(name) for name in ("event_id", "revision_hash", "vintage_id")}
    if "event_id" in raw and claims["event_id"] != event_id:
        raise _Quarantine("integrity_mismatch", "event_id does not match the payload")
    if "revision_hash" in raw and claims["revision_hash"] != revision:
        raise _Quarantine("integrity_mismatch", "revision_hash does not match the payload")
    if "vintage_id" in raw and claims["vintage_id"] != vintage:
        # The source hashed the available_at text it wrote; accept that spelling too.
        _, _, as_written = weather_hashes(
            location_id=raw["location_id"], model=raw["model"], valid_time=valid_text,
            available_at=raw["available_at"], values=hashed_values, units=units,
            provider_payload=raw["provider_payload"],
        )
        if claims["vintage_id"] != as_written:
            raise _Quarantine("integrity_mismatch", "vintage_id does not match the payload")

    actions = {a for v in variables.values() for a in v["repair_actions"]}  # type: ignore[union-attr]
    if any(changed for _, changed in times.values()):
        actions.add("timestamp_normalized_to_utc")
    flags = sorted(
        f"{name}:{flag}"
        for name, variable in variables.items()
        for flag in variable["quality_flags"]  # type: ignore[union-attr]
    )
    return accepted_decision_v2(
        rule_version=rule_version,
        domain="weather",
        received_sha256=received,
        identity={
            "event_id": event_id,
            "revision_hash": revision,
            "vintage_id": vintage,
            "location_id": raw["location_id"],
            "model": raw["model"],
            "valid_time": valid_text,
        },
        timestamps={
            "available_at": available_text,
            "collected_at": timestamp(collected),
            "ingested_at": timestamp(ingested),
            "issue_time": issue_time,
        },
        weather=variables,
        quality_flags=flags,
        repair_actions=sorted(actions),
    )


# --- Revision / vintage selection ----------------------------------------


def select_current_v2(
    decisions: Iterable[Mapping[str, Any]], *, available_before: str | None = None
) -> list[dict[str, Any]]:
    """Select the winning accepted decision per logical observation, per domain.

    PM2.5 follows rules-v1 ordering ``(collected_at, revision_hash, ingested_at)``.
    Weather picks the newest vintage ``(available_at, collected_at, revision_hash,
    ingested_at)``; with ``available_before`` only vintages available strictly
    before that instant compete. Selection happens before usability filtering, so
    an unusable newer revision/vintage removes an older usable one. Quarantined
    decisions never compete.
    """
    cutoff = None if available_before is None else utc_time(available_before, "available_before")
    latest: dict[tuple[str, str], tuple[tuple, dict[str, Any]]] = {}
    for decision in decisions:
        if decision["disposition"] != "accepted":
            continue
        identity, stamps = decision["identity"], decision["timestamps"]
        if decision["domain"] == "pm25":
            order: tuple = (
                utc_time(stamps["collected_at"], "collected_at"),
                identity["revision_hash"],
                utc_time(stamps["ingested_at"], "ingested_at"),
            )
        else:
            available = utc_time(stamps["available_at"], "available_at")
            if cutoff is not None and not available < cutoff:
                continue
            order = (
                available,
                utc_time(stamps["collected_at"], "collected_at"),
                identity["revision_hash"],
                utc_time(stamps["ingested_at"], "ingested_at"),
            )
        key = (str(decision["domain"]), str(identity["event_id"]))
        previous = latest.get(key)
        if previous is None or order > previous[0]:
            latest[key] = order, dict(decision)
    return [latest[key][1] for key in sorted(latest)]
