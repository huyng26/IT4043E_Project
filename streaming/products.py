"""Product semantics shared by batch and (later) speed code, in plain Python.

This is the reference for hourly PM2.5 products, weather products and quality
summaries. It uses no Spark, MongoDB or network, so ``streaming.spark_products``
is parity-tested against it and a speed job can recompute one key with
``pm25_hour_product`` / ``weather_product``.

The rules themselves are not here: decisions come from ``streaming.quality`` and
the winning revision from ``select_current_v2``. Revisions are selected *before*
usability is checked, so a null correction removes an older usable value.

Times inside facts and products are fixed-width UTC strings (``ORDER`` format,
microseconds), which sort chronologically and survive Spark and BSON unchanged.
"""

import hashlib
import json
import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from models import utc_time
from streaming.quality import rules_v2
from streaming.quality.contracts import (
    REPLAY_TOPIC,
    decode_wrapper_payload,
    validate_wrapper,
)
from streaming.quality.contracts_v2 import (
    PAIRED_TOPICS,
    TOPIC_DOMAINS,
    decode_wrapper_v2_payload,
)
from streaming.quality.coverage import SUPPORTED_CADENCE_SECONDS, expected_sensor_hours
from streaming.quality.rules import RULE_VERSION as RULES_V1
from streaming.quality.rules_v2 import RULE_VERSION as RULES_V2
from streaming.quality.rules_v2 import select_current_v2
from streaming.quality.warnings import compute_warnings

PRODUCT_SCHEMA_VERSION = 1
RULE_VERSIONS = (RULES_V1, RULES_V2)
DATASETS = ("live", "experiment")
LIVE_RUN_ID = "live"
EXPERIMENT_TOPICS = (REPLAY_TOPIC, *PAIRED_TOPICS)
IDENTITY_FIELDS = ("topic", "topic_epoch", "partition", "offset")
# An observation with these flags does not describe one PM2.5 station-hour.
NOT_HOURLY_FLAGS = frozenset({"unsupported_pollutant", "unsupported_reporting_period"})
REPORTED_WARNINGS = ("flatline", "spike")


# --- Keys and times -------------------------------------------------------


def order_text(value: datetime | str) -> str:
    """Fixed-width UTC text; lexicographic order is chronological order."""
    instant = utc_time(value, "time") if isinstance(value, str) else value.astimezone(timezone.utc)
    return instant.isoformat(timespec="microseconds")


def pm25_key(station_id: str, hour: datetime | str) -> str:
    return f"pm25|{station_id}|{order_text(hour)}"


def weather_key(location_id: str, model: str, valid_time: datetime | str) -> str:
    return f"weather|{location_id}|{model}|{order_text(valid_time)}"


def product_topics(dataset: str) -> tuple[str, ...]:
    """Topics of a dataset whose records can change a product."""
    if dataset == "live":
        return tuple(sorted(TOPIC_DOMAINS))
    if dataset == "experiment":
        return EXPERIMENT_TOPICS
    raise ValueError(f"dataset must be one of {DATASETS}")


def _text(value: Any) -> str | None:
    """JSON may carry lone surrogates, which neither Spark nor BSON can store."""
    if value is None:
        return None
    return str(value).encode("utf-8", "backslashreplace").decode("utf-8")


# --- One archived record -> one outcome ------------------------------------


def decide_payload(payload: bytes, *, source_topic: str, rule_version: str) -> dict[str, Any]:
    """Apply the shared rules of one version; the result is always a decision v2."""
    if rule_version == RULES_V2:
        return rules_v2.evaluate_payload_v2(
            payload, source_topic=source_topic, rule_version=rule_version
        )
    if rule_version == RULES_V1 and TOPIC_DOMAINS.get(source_topic) == "pm25":
        # rules-v2 defines the (lossless) v1 -> decision-v2 re-expression.
        return rules_v2._pm25(bytes(payload), rule_version)
    raise ValueError(f"unsupported rule version: {rule_version}")


def _not_json_number(value: str) -> None:
    raise ValueError(f"nonstandard JSON number: {value}")


def decide_record(
    topic: str, value: bytes | None, *, dataset: str, run_id: str, rule_version: str
) -> dict[str, Any]:
    """Unwrap one archived Kafka value and decide it.

    ``outcome`` is ``decision``, ``rejected`` (broken transport wrapper, or a value
    the rules cannot process at all), ``other_run`` or ``not_processed`` (topic or
    domain this rule version makes no product from). Malformed *inner* bytes are an
    ordinary quarantine decision.
    """
    result: dict[str, Any] = {
        "outcome": "decision", "reason": None, "delivery_id": None,
        "payload_sha256": None, "decision": None,
    }
    payload = b"" if value is None else bytes(value)
    source_topic = topic
    if topic not in product_topics(dataset):
        return {**result, "outcome": "not_processed", "reason": "topic"}
    if dataset == "experiment":
        try:
            wrapper = json.loads(payload.decode("utf-8"), parse_constant=_not_json_number)
            if topic == REPLAY_TOPIC:
                validate_wrapper(wrapper)
                payload = decode_wrapper_payload(wrapper)
            else:
                payload = decode_wrapper_v2_payload(wrapper, topic=topic)
        except (ValueError, RecursionError) as error:
            return {**result, "outcome": "rejected", "reason": "invalid_wrapper",
                    "detail": _text(error)}
        if wrapper["run_id"] != run_id:
            return {**result, "outcome": "other_run"}
        source_topic = wrapper["original_topic"]
        result.update(
            delivery_id=_text(wrapper["delivery_id"]), payload_sha256=wrapper["payload_sha256"]
        )
    else:
        result["payload_sha256"] = hashlib.sha256(payload).hexdigest()
    if rule_version == RULES_V1 and TOPIC_DOMAINS[source_topic] != "pm25":
        return {**result, "outcome": "not_processed", "reason": "domain_not_in_rules"}
    try:
        decision = decide_payload(payload, source_topic=source_topic, rule_version=rule_version)
    except (ValueError, OverflowError, RecursionError) as error:
        # One poison record must not block every later rebuild.
        return {**result, "outcome": "rejected", "reason": "rule_error", "detail": _text(error)}
    return {**result, "decision": decision}


def fact_from_decision(decision: Mapping[str, Any]) -> dict[str, Any]:
    """Flatten a decision v2 into the typed columns products are computed from."""
    fact: dict[str, Any] = {
        "domain": decision["domain"],
        "disposition": decision["disposition"],
        "quarantine_reason": decision["reason"],
        "usable": decision["usable"],
        "quality_flags": [_text(f) for f in decision["quality_flags"]],
        "repair_actions": list(decision["repair_actions"]),
    }
    if decision["disposition"] != "accepted":
        return fact
    identity, stamps = decision["identity"], decision["timestamps"]
    fact.update(
        event_id=identity["event_id"],
        revision_hash=identity["revision_hash"],
        collected_at=order_text(stamps["collected_at"]),
        ingested_at=order_text(stamps["ingested_at"]),
    )
    if decision["domain"] == "pm25":
        value = decision["pm25"]["value_ug_m3"]
        fact.update(
            station_id=_text(identity["station_id"]),
            sensor_id=_text(identity["sensor_id"]),
            event_time=order_text(identity["period_start"]),
            value=None if value is None else float(value),
            hourly=not NOT_HOURLY_FLAGS & set(decision["quality_flags"]),
        )
        return fact
    fact.update(
        location_id=_text(identity["location_id"]),
        model=_text(identity["model"]),
        event_time=order_text(identity["valid_time"]),
        vintage_id=identity["vintage_id"],
        available_at=order_text(stamps["available_at"]),
        issue_time=None if stamps["issue_time"] is None else order_text(stamps["issue_time"]),
        variables=[
            {
                "name": _text(name),
                "value": None if v["canonical_value"] is None else float(v["canonical_value"]),
                "unit": v["canonical_unit"],
                "usable": v["usable"],
                "flags": list(v["quality_flags"]),
            }
            for name, v in sorted(decision["weather"]["variables"].items())
        ],
    )
    return fact


# --- Products for one key --------------------------------------------------


def station_coverage(
    sensors: list[Mapping[str, Any]] | None, *, hour: str, usable_sensor_ids: Iterable[str]
) -> tuple[float | None, str | None]:
    """Usable share of the station's expected sensors, or null with a reason.

    ``sensors`` are this station's rows of a parsed coverage catalog
    (``streaming.quality.coverage.parse_catalog``); ``None`` means no catalog was
    supplied. Expectations never come from the data itself.
    """
    if sensors is None:
        return None, "catalog_not_provided"
    if not sensors:
        return None, "station_not_in_catalog"
    known = [s for s in sensors if s["expected_period_seconds"] == SUPPORTED_CADENCE_SECONDS]
    if not known:
        return None, "cadence_unknown"
    end = order_text(utc_time(hour, "hour") + timedelta(hours=1))
    expected = {
        s["sensor_id"] for s in known
        if (s["active_from"] is None or order_text(s["active_from"]) <= hour)
        and (s["active_to"] is None or end <= order_text(s["active_to"]))
    }
    if not expected:
        return None, "no_expected_sensor"
    return len(expected & set(usable_sensor_ids)) / len(expected), None


def pm25_hour_product(
    current: Iterable[Mapping[str, Any]],
    *,
    station_id: str,
    hour: str,
    station_sensors: list[Mapping[str, Any]] | None = None,
    warnings: Iterable[str] = (),
) -> dict[str, Any]:
    """Station-hour product from the *winning* revision of each sensor-hour.

    Always returns a row. When no reading is usable the value is an explicit null
    and ``reason`` names the quality flags that caused it.
    """
    facts = [f for f in current if f["hourly"]]
    usable = [f for f in facts if f["usable"]]
    coverage, coverage_reason = station_coverage(
        station_sensors, hour=hour, usable_sensor_ids=[f["sensor_id"] for f in usable]
    )
    flags = sorted({flag for f in facts for flag in f["quality_flags"]})
    return {
        "key": pm25_key(station_id, hour),
        "station_id": station_id,
        "hour_start": hour,
        "value_ug_m3": math.fsum(f["value"] / len(usable) for f in usable) if usable else None,
        "usable": bool(usable),
        "reason": None if usable else (",".join(flags) or "no_observation"),
        "coverage": coverage,
        "coverage_reason": coverage_reason,
        "observation_count": len(facts),
        "usable_count": len(usable),
        "quality_flags": flags,
        "warnings": sorted(set(warnings)),
    }


def weather_product(vintages: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """All vintages of one location/model/valid time, newest first.

    Vintages are kept, not collapsed, so a reader can ask what was available before
    a forecast origin. Copies of one vintage collapse to the newest capture.
    """
    best: dict[str, Mapping[str, Any]] = {}
    for fact in vintages:
        held = best.get(fact["vintage_id"])
        if held is None or _capture(fact) > _capture(held):
            best[fact["vintage_id"]] = fact
    ordered = sorted(best.values(), key=vintage_order, reverse=True)
    if not ordered:
        raise ValueError("a weather product needs at least one vintage")
    first = ordered[0]
    return {
        "key": weather_key(first["location_id"], first["model"], first["event_time"]),
        "location_id": first["location_id"],
        "model": first["model"],
        "valid_time": first["event_time"],
        "vintages": [
            {
                "vintage_id": f["vintage_id"],
                "vintage_order": vintage_order(f),
                "available_at": f["available_at"],
                "collected_at": f["collected_at"],
                "issue_time": f["issue_time"],
                "variables": [dict(v) for v in f["variables"]],
            }
            for f in ordered
        ],
    }


def _capture(fact: Mapping[str, Any]) -> tuple[str, str]:
    return fact["collected_at"], fact["ingested_at"]


def vintage_order(fact: Mapping[str, Any]) -> str:
    """Same order as ``select_current_v2``; also comparable with a bare time."""
    return f"{fact['available_at']}|{fact['collected_at']}|{fact['revision_hash']}"


# --- Whole-dataset reference -------------------------------------------------


def resolve_records(
    records: Iterable[Mapping[str, Any]],
    cutoff: Iterable[Mapping[str, Any]],
    *,
    dataset: str,
    run_id: str,
    rule_version: str,
) -> tuple[list[dict[str, Any]], Counter]:
    """Unique decided deliveries at or below the cutoff, plus transport counts.

    Archive copies collapse on the broker identity. In an experiment, republished
    copies of a delivery collapse on the delivery ID; the lowest broker position
    wins and a later copy with different bytes is a conflict, not an update.
    """
    ranges = {(c["topic"], c["topic_epoch"], c["partition"]): c for c in cutoff}
    unique: dict[tuple, Mapping[str, Any]] = {}
    for record in records:
        held = ranges.get((record["topic"], record["topic_epoch"], record["partition"]))
        if held is None or not held["start_offset"] <= record["offset"] <= held["end_offset"]:
            continue
        unique[tuple(record[f] for f in IDENTITY_FIELDS)] = record
    transport: Counter = Counter(records=len(unique))
    deliveries: dict[str, str] = {}
    decided = []
    for identity in sorted(unique):
        record = unique[identity]
        result = decide_record(
            record["topic"], record["value"], dataset=dataset, run_id=run_id,
            rule_version=rule_version,
        )
        outcome, delivery = result["outcome"], result["delivery_id"]
        if outcome == "decision" and delivery is not None:
            if delivery not in deliveries:
                deliveries[delivery] = result["payload_sha256"]
            elif deliveries[delivery] == result["payload_sha256"]:
                outcome = "redelivered"
            else:
                outcome, result["reason"] = "rejected", "conflicting_redelivery"
        if outcome != "decision":
            transport[transport_label(outcome, result["reason"])] += 1
            continue
        transport["decision"] += 1
        decided.append({**result, "kafka_timestamp": record.get("kafka_timestamp"),
                        **dict(zip(IDENTITY_FIELDS, identity))})
    return decided, transport


def transport_label(outcome: str, reason: str | None) -> str:
    return outcome if reason is None else f"{outcome}:{reason}"


def _hour(text: str) -> str:
    return text[:13] + ":00:00.000000+00:00"


def quality_buckets(
    decided: Iterable[Mapping[str, Any]],
    *,
    catalog: list[Mapping[str, Any]] | None = None,
    window: tuple[datetime, datetime] | None = None,
) -> list[dict[str, Any]]:
    """Per-domain hourly counts that sum to any hour-aligned window.

    An accepted delivery counts in its event hour. A quarantined one has no trusted
    event time, so it counts in the hour the broker received it. Expected
    sensor-hours exist only for a known catalog and an explicit window.
    """
    decided = list(decided)
    buckets: dict[tuple[str, str | None], dict[str, Any]] = {}

    def bucket(domain: str, hour: str | None) -> dict[str, Any]:
        return buckets.setdefault((domain, hour), {
            "domain": domain, "hour": hour, "deliveries": 0, "accepted": 0,
            "quarantined": 0, "usable": 0, "counts": Counter(),
            "expected_sensor_hours": 0, "usable_expected_sensor_hours": 0,
        })

    for item in decided:
        fact = fact_from_decision(item["decision"])
        hour = fact.get("event_time")
        if hour is None and item.get("kafka_timestamp") is not None:
            hour = order_text(item["kafka_timestamp"])
        row = bucket(fact["domain"], None if hour is None else _hour(hour))
        row["deliveries"] += 1
        row["accepted" if fact["disposition"] == "accepted" else "quarantined"] += 1
        row["usable"] += fact["usable"]
        for name in fact["quality_flags"]:
            row["counts"]["flag", name] += 1
        for name in fact["repair_actions"]:
            row["counts"]["repair", name] += 1
        if fact["quarantine_reason"]:
            row["counts"]["quarantine", fact["quarantine_reason"]] += 1
    if catalog is not None and window is not None:
        usable = {
            (f["station_id"], f["sensor_id"], f["event_time"])
            for f in map(fact_from_decision, select_current_v2(d["decision"] for d in decided))
            if f["domain"] == "pm25" and f["hourly"] and f["usable"]
        }
        for expected in expected_sensor_hours(
            catalog, window_start=window[0], window_end=window[1]
        ):
            hour = order_text(expected["hour"])  # type: ignore[arg-type]
            row = bucket("pm25", hour)
            row["expected_sensor_hours"] += 1
            row["usable_expected_sensor_hours"] += (
                expected["station_id"], expected["sensor_id"], hour) in usable
    return [
        {**row, "counts": [
            {"kind": kind, "name": name, "count": count}
            for (kind, name), count in sorted(row["counts"].items())
        ]}
        for _, row in sorted(buckets.items(), key=lambda item: (item[0][0], item[0][1] or ""))
    ]


def build_products(
    records: Iterable[Mapping[str, Any]],
    cutoff: Iterable[Mapping[str, Any]],
    *,
    dataset: str,
    run_id: str,
    rule_version: str,
    catalog: list[Mapping[str, Any]] | None = None,
    window: tuple[datetime, datetime] | None = None,
) -> dict[str, Any]:
    """Every product of a bounded input, in memory. The Spark job must agree."""
    decided, transport = resolve_records(
        records, cutoff, dataset=dataset, run_id=run_id, rule_version=rule_version
    )
    decisions = [d["decision"] for d in decided]
    current = select_current_v2(decisions)
    warned = {
        e["event_id"]: e["status"] for e in compute_warnings(current)["entries"]
        if e["domain"] == "pm25" and e["status"] in REPORTED_WARNINGS
    }
    hours: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for fact in map(fact_from_decision, current):
        if fact["domain"] == "pm25" and fact["hourly"]:
            hours[fact["station_id"], fact["event_time"]].append(fact)
    vintages: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for fact in map(fact_from_decision, decisions):
        if fact["domain"] == "weather" and fact["disposition"] == "accepted":
            vintages[fact["event_id"]].append(fact)
    return {
        "pm25": [
            pm25_hour_product(
                facts, station_id=station, hour=hour,
                station_sensors=None if catalog is None
                else [s for s in catalog if s["station_id"] == station],
                warnings=[warned[f["event_id"]] for f in facts if f["event_id"] in warned],
            )
            for (station, hour), facts in sorted(hours.items())
        ],
        "weather": sorted((weather_product(v) for v in vintages.values()), key=lambda p: p["key"]),
        "summaries": quality_buckets(decided, catalog=catalog, window=window),
        "transport": dict(sorted(transport.items())),
    }
