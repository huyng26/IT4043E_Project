"""Paired multisource quality contracts: wrapper v2 and decision v2 (P1.5/P2).

Version 1 shapes in ``streaming.quality.contracts`` stay unchanged and keep
serving ``quality_replay_raw``. Version 2 adds:

* a **wrapper** for paired normal/noisy experiment runs over both source domains
  (``air_quality_raw`` and ``weather_raw``), published only to the exact topics
  ``quality_replay_normal`` and ``quality_replay_noisy``;
* a **decision** that carries its domain, a trusted identity block (or none for
  quarantine), timestamps, the PM2.5 value or a per-variable weather map, and the
  transformation lineage (repair actions) at both record and variable level.

Neither shape may carry original values, fault labels or expected outcomes; those
live only in the evaluator manifest (``streaming.quality_paired``).
"""

import base64
import binascii
from collections.abc import Mapping, Sequence

from models import utc_time
from streaming.quality.contracts import (
    EXPERIMENT_DATASET_KIND,
    QUARANTINE_REASONS,
    REPAIR_ACTIONS,
    REPLAY_TOPIC,
    sha256_hex,
)

WRAPPER_V2_SCHEMA_VERSION = 2
DECISION_V2_SCHEMA_VERSION = 2

MODES = ("normal", "noisy")
# Exact allowlist: a prefix match would let an unrelated topic through.
MODE_TOPICS = {"normal": "quality_replay_normal", "noisy": "quality_replay_noisy"}
PAIRED_TOPICS = tuple(MODE_TOPICS.values())
# The one allowlist of experiment topics. The wrapper v1 publisher, both dispatchers,
# the Spark jobs' arguments and kafka-init (deploy/k3s/config/create-topics.sh) all
# use exactly these names; no prefix matching anywhere (P4.1).
EXPERIMENT_TOPICS = (REPLAY_TOPIC, *PAIRED_TOPICS)
TOPIC_WRAPPER_VERSIONS = {REPLAY_TOPIC: 1, **{topic: 2 for topic in PAIRED_TOPICS}}

DOMAIN_TOPICS = {"pm25": "air_quality_raw", "weather": "weather_raw"}
TOPIC_DOMAINS = {topic: domain for domain, topic in DOMAIN_TOPICS.items()}
DOMAINS = tuple(DOMAIN_TOPICS)

WRAPPER_V2_FIELDS = (
    "schema_version",
    "comparison_id",
    "run_id",
    "mode",
    "dataset_kind",
    "delivery_id",
    "original_topic",
    "original_key_base64",
    "source_record_ref",
    "payload_base64",
    "payload_sha256",
    "scheduled_release_index",
    "published_at",
)
SOURCE_RECORD_REF_FIELDS = ("snapshot_sha256", "record_number")

# Record-level lineage. v1 actions keep their meaning; v2 adds weather actions.
REPAIR_ACTIONS_V2 = REPAIR_ACTIONS + (
    "unit_converted_to_canonical",
    "wind_direction_360_normalized",
)
VARIABLE_FLAGS = (
    "missing_value",
    "unparseable_value",
    "unsupported_unit",
    "unsupported_variable",
    "out_of_physical_range",
)
VARIABLE_FIELDS = (
    "received_value",
    "received_unit",
    "canonical_value",
    "canonical_unit",
    "quality_flags",
    "repair_actions",
    "usable",
)

DECISION_V2_FIELDS = (
    "schema_version",
    "rule_version",
    "domain",
    "disposition",
    "reason",
    "detail",
    "received_sha256",
    "identity",
    "timestamps",
    "pm25",
    "weather",
    "quality_flags",
    "usable",
    "repair_actions",
    "warnings",
)
PM25_IDENTITY_FIELDS = (
    "event_id", "revision_hash", "station_id", "sensor_id", "period_start", "period_end",
)
WEATHER_IDENTITY_FIELDS = (
    "event_id", "revision_hash", "vintage_id", "location_id", "model", "valid_time",
)
PM25_TIMESTAMP_FIELDS = ("collected_at", "ingested_at")
WEATHER_TIMESTAMP_FIELDS = ("available_at", "collected_at", "ingested_at", "issue_time")
PM25_FIELDS = ("received_value", "received_unit", "value_ug_m3", "claimed_revision_hash")


def _nonempty(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(c in "0123456789abcdef" for c in value)
    )


def _exact(value: object, names: Sequence[str], what: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{what} must be an object")
    missing = set(names) - value.keys()
    unknown = value.keys() - set(names)
    if missing:
        raise ValueError(f"missing {what} fields: " + ", ".join(sorted(missing)))
    if unknown:
        raise ValueError(f"unexpected {what} fields: " + ", ".join(sorted(map(str, unknown))))
    return value


def _strings(value: object, what: str) -> list[str]:
    if not isinstance(value, list) or any(not isinstance(v, str) for v in value):
        raise ValueError(f"{what} must be a list of strings")
    return value


def _b64(value: object, what: str) -> bytes:
    if not isinstance(value, str):
        raise ValueError(f"{what} must be a base64 string")
    try:
        raw = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError) as error:
        raise ValueError(f"{what} is not valid base64") from error
    if base64.b64encode(raw).decode("ascii") != value:
        raise ValueError(f"{what} must use canonical padded base64")
    return raw


# --- Wrapper v2 -----------------------------------------------------------


def build_wrapper_v2(
    *,
    comparison_id: str,
    run_id: str,
    mode: str,
    delivery_id: str,
    original_topic: str,
    original_key: bytes | None,
    source_record_ref: Mapping[str, object],
    payload: bytes,
    scheduled_release_index: int,
) -> dict[str, object]:
    """Wrap exact payload bytes for one planned paired delivery; unpublished."""
    wrapper = {
        "schema_version": WRAPPER_V2_SCHEMA_VERSION,
        "comparison_id": comparison_id,
        "run_id": run_id,
        "mode": mode,
        "dataset_kind": EXPERIMENT_DATASET_KIND,
        "delivery_id": delivery_id,
        "original_topic": original_topic,
        "original_key_base64": None
        if original_key is None
        else base64.b64encode(original_key).decode("ascii"),
        "source_record_ref": dict(source_record_ref),
        "payload_base64": base64.b64encode(payload).decode("ascii"),
        "payload_sha256": sha256_hex(payload),
        "scheduled_release_index": scheduled_release_index,
        "published_at": None,
    }
    return validate_wrapper_v2(wrapper)


def validate_wrapper_v2(
    wrapper: object, *, topic: str | None = None, run_id: str | None = None
) -> dict[str, object]:
    """Return the wrapper if it exactly matches the v2 transport contract.

    ``topic`` and ``run_id``, when given, are the frozen run context: a wrapper
    whose mode contradicts its topic, or that belongs to another run, is rejected.
    """
    _exact(wrapper, WRAPPER_V2_FIELDS, "wrapper")
    assert isinstance(wrapper, dict)
    if type(wrapper["schema_version"]) is not int or (
        wrapper["schema_version"] != WRAPPER_V2_SCHEMA_VERSION
    ):
        raise ValueError(f"wrapper schema_version must be {WRAPPER_V2_SCHEMA_VERSION}")
    for field in ("comparison_id", "run_id", "delivery_id"):
        if not _nonempty(wrapper[field]):
            raise ValueError(f"{field} must be a nonempty string")
    if wrapper["mode"] not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    if topic is not None:
        if topic not in PAIRED_TOPICS:
            raise ValueError(f"topic is not an allowed paired experiment topic: {topic}")
        if MODE_TOPICS[wrapper["mode"]] != topic:
            raise ValueError("wrapper mode contradicts its topic")
    if run_id is not None and wrapper["run_id"] != run_id:
        raise ValueError("wrapper belongs to a different run")
    if wrapper["dataset_kind"] != EXPERIMENT_DATASET_KIND:
        raise ValueError(f"dataset_kind must be {EXPERIMENT_DATASET_KIND}")
    if wrapper["original_topic"] not in TOPIC_DOMAINS:
        raise ValueError("original_topic is not a supported source topic")
    if wrapper["original_key_base64"] is not None:
        _b64(wrapper["original_key_base64"], "original_key_base64")
    ref = _exact(wrapper["source_record_ref"], SOURCE_RECORD_REF_FIELDS, "source_record_ref")
    if not _is_sha256(ref["snapshot_sha256"]):
        raise ValueError("source_record_ref.snapshot_sha256 must be a SHA-256 digest")
    if type(ref["record_number"]) is not int or ref["record_number"] < 0:
        raise ValueError("source_record_ref.record_number must be a nonnegative integer")
    payload = _b64(wrapper["payload_base64"], "payload_base64")
    if wrapper["payload_sha256"] != sha256_hex(payload):
        raise ValueError("payload_sha256 does not match the decoded payload")
    index = wrapper["scheduled_release_index"]
    if type(index) is not int or index < 0:
        raise ValueError("scheduled_release_index must be a nonnegative integer")
    if wrapper["published_at"] is not None:
        utc_time(wrapper["published_at"], "published_at")
    return wrapper


def decode_wrapper_v2_payload(wrapper: object, **context: str | None) -> bytes:
    """Validate the wrapper and return its exact (possibly malformed) inner bytes."""
    return base64.b64decode(validate_wrapper_v2(wrapper, **context)["payload_base64"])


# --- Decision v2 ----------------------------------------------------------


def quarantined_decision_v2(
    *, rule_version: str, domain: str, received_sha256: str, reason: str, detail: str
) -> dict[str, object]:
    """Terminal decision without a trusted identity; it can never retract a fact."""
    decision = {field: None for field in DECISION_V2_FIELDS}
    decision.update(
        schema_version=DECISION_V2_SCHEMA_VERSION,
        rule_version=rule_version,
        domain=domain,
        disposition="quarantined",
        reason=reason,
        detail=detail,
        received_sha256=received_sha256,
        quality_flags=[],
        usable=False,
        repair_actions=[],
        warnings=[],
    )
    return validate_decision_v2(decision)


def accepted_decision_v2(
    *,
    rule_version: str,
    domain: str,
    received_sha256: str,
    identity: Mapping[str, str],
    timestamps: Mapping[str, str | None],
    pm25: Mapping[str, object] | None = None,
    weather: Mapping[str, Mapping[str, object]] | None = None,
    quality_flags: Sequence[str],
    repair_actions: Sequence[str],
) -> dict[str, object]:
    """Terminal decision for an identifiable revision or weather vintage.

    PM2.5 is usable when it has no flags. A weather vintage is usable when at
    least one variable is usable: one bad variable never hides the others.
    """
    if domain == "pm25":
        usable = not quality_flags
    else:
        usable = any(v["usable"] for v in (weather or {}).values())
    decision = {
        "schema_version": DECISION_V2_SCHEMA_VERSION,
        "rule_version": rule_version,
        "domain": domain,
        "disposition": "accepted",
        "reason": None,
        "detail": None,
        "received_sha256": received_sha256,
        "identity": dict(identity),
        "timestamps": dict(timestamps),
        "pm25": None if pm25 is None else dict(pm25),
        "weather": None
        if weather is None
        else {"variables": {k: dict(v) for k, v in sorted(weather.items())}},
        "quality_flags": list(quality_flags),
        "usable": usable,
        "repair_actions": [a for a in REPAIR_ACTIONS_V2 if a in set(repair_actions)],
        "warnings": [],
    }
    return validate_decision_v2(decision)


def validate_decision_v2(decision: object) -> dict[str, object]:
    """Check the decision shape and the invariants consumers rely on."""
    _exact(decision, DECISION_V2_FIELDS, "decision")
    assert isinstance(decision, dict)
    if decision["schema_version"] != DECISION_V2_SCHEMA_VERSION:
        raise ValueError("unsupported decision schema_version")
    if not _nonempty(decision["rule_version"]):
        raise ValueError("rule_version must be a nonempty string")
    domain = decision["domain"]
    if domain not in DOMAINS:
        raise ValueError(f"domain must be one of {DOMAINS}")
    if not _is_sha256(decision["received_sha256"]):
        raise ValueError("received_sha256 must be a SHA-256 digest")
    _strings(decision["quality_flags"], "quality_flags")
    _strings(decision["warnings"], "warnings")
    actions = _strings(decision["repair_actions"], "repair_actions")
    if any(action not in REPAIR_ACTIONS_V2 for action in actions):
        raise ValueError("unknown repair action")
    if not isinstance(decision["usable"], bool):
        raise ValueError("usable must be a boolean")
    if decision["disposition"] == "quarantined":
        if decision["reason"] not in QUARANTINE_REASONS:
            raise ValueError("quarantined decisions require a known reason")
        for field in ("identity", "timestamps", "pm25", "weather"):
            if decision[field] is not None:
                raise ValueError("quarantined decisions carry no identity or values")
        if decision["usable"] or decision["quality_flags"] or actions:
            raise ValueError("quarantined decisions have no usable value or repairs")
        return decision
    if decision["disposition"] != "accepted":
        raise ValueError("disposition must be accepted or quarantined")
    if decision["reason"] is not None:
        raise ValueError("accepted decisions have no quarantine reason")
    if domain == "pm25":
        identity = _exact(decision["identity"], PM25_IDENTITY_FIELDS, "identity")
        _exact(decision["timestamps"], PM25_TIMESTAMP_FIELDS, "timestamps")
        _exact(decision["pm25"], PM25_FIELDS, "pm25")
        if decision["weather"] is not None:
            raise ValueError("PM2.5 decisions have no weather block")
        if decision["usable"] != (not decision["quality_flags"]):
            raise ValueError("PM2.5 usable must equal the absence of quality flags")
    else:
        identity = _exact(decision["identity"], WEATHER_IDENTITY_FIELDS, "identity")
        stamps = _exact(decision["timestamps"], WEATHER_TIMESTAMP_FIELDS, "timestamps")
        if decision["pm25"] is not None:
            raise ValueError("weather decisions have no PM2.5 block")
        weather = _exact(decision["weather"], ("variables",), "weather")
        variables = weather["variables"]
        if not isinstance(variables, dict) or not variables:
            raise ValueError("weather variables must be a nonempty object")
        for name, variable in variables.items():
            _exact(variable, VARIABLE_FIELDS, f"weather variable {name}")
            flags = _strings(variable["quality_flags"], "variable quality_flags")
            if any(flag not in VARIABLE_FLAGS for flag in flags):
                raise ValueError("unknown variable quality flag")
            repairs = _strings(variable["repair_actions"], "variable repair_actions")
            if any(action not in REPAIR_ACTIONS_V2 for action in repairs):
                raise ValueError("unknown variable repair action")
            if variable["usable"] != (not flags):
                raise ValueError("variable usable must equal the absence of flags")
            if variable["usable"] and variable["canonical_value"] is None:
                raise ValueError("a usable variable needs a canonical value")
        if decision["usable"] != any(v["usable"] for v in variables.values()):
            raise ValueError("weather usable must mean at least one usable variable")
        if stamps["issue_time"] is not None:
            utc_time(stamps["issue_time"], "issue_time")
    for field in ("event_id", "revision_hash"):
        if not _is_sha256(identity[field]):
            raise ValueError(f"identity.{field} must be a SHA-256 digest")
    return decision


def check_experiment_topics(topics: Sequence[str]) -> tuple[str, ...]:
    """Return ``topics`` if every one is an exact member of ``EXPERIMENT_TOPICS``."""
    if isinstance(topics, str) or not topics:
        raise ValueError("a nonempty list of experiment topics is required")
    unknown = [topic for topic in topics if topic not in EXPERIMENT_TOPICS]
    if unknown:
        raise ValueError(
            f"not experiment topics: {', '.join(map(repr, unknown))}; "
            f"allowed: {', '.join(EXPERIMENT_TOPICS)}"
        )
    return tuple(dict.fromkeys(topics))
