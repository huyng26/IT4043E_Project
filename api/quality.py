"""Sanitized, bounded views of stored quality decisions.

Delivery IDs are never returned: the paired builder puts the planned role in them
(``…:r12:correction``), which is an evaluator label. Payload bytes are never
returned either; only the received hash and short excerpts of the decided fields.
"""

from collections.abc import Mapping
from typing import Any

MAX_TEXT = 160
KINDS = ("repair", "quarantine", "flag")


def excerpt(value: Any) -> Any:
    """A JSON scalar that is safe and short enough to display."""
    if value is None or isinstance(value, (bool, int, float)):
        # Arbitrary-precision integers from a payload would not survive a browser.
        return value if not isinstance(value, int) or abs(value) < 2**53 else str(value)[:MAX_TEXT]
    text = "".join(c if c.isprintable() else " " for c in str(value)[: MAX_TEXT + 1])
    return text if len(text) <= MAX_TEXT else text[:MAX_TEXT] + "…"


def _field(name: str, value: Mapping[str, Any], canonical: Any, unit: Any) -> dict[str, Any]:
    return {
        "name": name,
        "received_value": excerpt(value.get("received_value")),
        "received_unit": excerpt(value.get("received_unit")),
        "canonical_value": canonical,
        "canonical_unit": unit,
        "usable": bool(value.get("usable")),
        "flags": list(value.get("quality_flags") or []),
        "repairs": list(value.get("repair_actions") or []),
    }


def record_kinds(decision: Mapping[str, Any]) -> list[str]:
    """Overlapping attributes, not mutually exclusive categories."""
    kinds = []
    if decision.get("repair_actions"):
        kinds.append("repair")
    if decision.get("disposition") == "quarantined":
        kinds.append("quarantine")
    if decision.get("quality_flags"):
        kinds.append("flag")
    return kinds


def sanitize_decision(decision: Mapping[str, Any], *, record_id: str) -> dict[str, Any]:
    """Public view of a decision v1 (PM2.5 only) or v2 (both domains)."""
    domain = decision.get("domain") or "pm25"
    accepted = decision.get("disposition") == "accepted"
    identity = decision.get("identity") or (decision if accepted else {})
    fields = []
    if accepted and domain == "weather":
        for name, variable in sorted(decision["weather"]["variables"].items()):
            if variable.get("quality_flags") or variable.get("repair_actions"):
                fields.append(_field(name, variable, variable.get("canonical_value"),
                                     variable.get("canonical_unit")))
    elif accepted:
        value = decision.get("pm25") or decision
        fields.append(_field(
            "pm25",
            {**value, "usable": decision.get("usable"),
             "quality_flags": decision.get("quality_flags"),
             "repair_actions": decision.get("repair_actions")},
            value.get("value_ug_m3") if decision.get("usable") else None, "µg/m³"))
    return {
        "record_id": record_id,
        "domain": domain,
        "kinds": record_kinds(decision),
        "disposition": decision["disposition"],
        "reason": decision.get("reason"),
        "detail": excerpt(decision.get("detail")),
        "rule_version": decision.get("rule_version"),
        "station_id": identity.get("station_id"),
        "location_id": identity.get("location_id"),
        "event_time": identity.get("period_start") or identity.get("valid_time"),
        "usable": bool(decision.get("usable")),
        "flags": list(decision.get("quality_flags") or []),
        "repairs": list(decision.get("repair_actions") or []),
        "fields": fields,
        "payload_sha256": decision.get("received_sha256"),
    }


def matches(record: Mapping[str, Any], *, domain: str | None, kind: str | None,
            reason: str | None) -> bool:
    if domain and record["domain"] != domain:
        return False
    if kind and kind not in record["kinds"]:
        return False
    if reason:
        # Weather record flags are "<variable>:<flag>"; match either spelling.
        flags = {f for flag in record["flags"] for f in (flag, flag.rsplit(":", 1)[-1])}
        return reason == record["reason"] or reason in flags or reason in record["repairs"]
    return True
