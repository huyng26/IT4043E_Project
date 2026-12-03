"""Pure source-envelope validation shared by live processing and snapshot export."""

import math

from models import digest, timestamp, utc_time


def validate_weather(envelope):
    if envelope.get("source") != "open-meteo":
        raise ValueError("weather source must be open-meteo")
    for field in ("location_id", "model"):
        if not isinstance(envelope.get(field), str) or not envelope[field]:
            raise ValueError(f"weather {field} must be a nonempty string")
    valid = utc_time(envelope["valid_time"], "valid_time")
    available = utc_time(envelope["available_at"], "available_at")
    collected = utc_time(envelope["collected_at"], "collected_at")
    ingested = utc_time(envelope["ingested_at"], "ingested_at")
    if (
        valid.minute
        or valid.second
        or valid.microsecond
        or not available <= collected <= ingested
    ):
        raise ValueError(
            "weather requires hourly time and available <= collected <= ingested"
        )
    values, units = envelope["values"], envelope["units"]
    if not isinstance(values, dict) or not values or not isinstance(units, dict):
        raise ValueError("weather values and units must be objects")
    for name, value in values.items():
        if not isinstance(units.get(name), str) or not units[name]:
            raise ValueError("weather variables require units")
        if value is not None and (
            type(value) not in (int, float) or not math.isfinite(value)
        ):
            raise ValueError("weather values must be finite numbers or null")
    if not isinstance(envelope["provider_payload"], dict):
        raise TypeError("weather provider_payload must be an object")
    identity = {
        "source": "open-meteo",
        "location_id": envelope["location_id"],
        "valid_time": timestamp(valid),
        "model": envelope["model"],
    }
    revision = digest(
        {
            "values": values,
            "units": units,
            "provider_payload": envelope["provider_payload"],
        }
    )
    vintage = digest(
        {
            **identity,
            "available_at": envelope["available_at"],
            "revision_hash": revision,
        }
    )
    if (
        envelope.get("event_id"),
        envelope.get("revision_hash"),
        envelope.get("vintage_id"),
    ) != (
        digest(identity),
        revision,
        vintage,
    ):
        raise ValueError("weather identity/revision/vintage does not match its payload")
    envelope["quality_flags"] = [
        f"missing:{name}" for name, value in values.items() if value is None
    ]

