"""Synthetic multisource snapshots for the paired quality tests (not real data)."""

import copy
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from collectors.snapshot import export_snapshot, outbox_records
from models import MeasurementEvent, canonical_json, timestamp
from streaming.quality.rules_v2 import weather_hashes

FIXTURES = Path(__file__).parent / "fixtures" / "snapshot"
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
FETCH = "2026-01-03T00:00:00.123456Z"


def _fixture_envelopes():
    rows = [json.loads(line) for line in (FIXTURES / "outbox.jsonl").read_text().splitlines()]
    return rows[0]["envelope"], rows[1]["envelope"]


def pm25_envelope(station: int, sensor: str, hour: int, value, unit="µg/m³"):
    base, _ = _fixture_envelopes()
    envelope = copy.deepcopy(base)
    start = START + timedelta(hours=hour)
    envelope.update(
        station_id=f"openaq:{station}", sensor_id=sensor, value=value, unit=unit,
        period_start=timestamp(start), period_end=timestamp(start + timedelta(hours=1)),
        collected_at=FETCH, ingested_at=FETCH,
    )
    envelope["provider_payload"] = {**envelope["provider_payload"], "value": value}
    event = MeasurementEvent.from_dict(envelope)
    envelope.update(event_id=event.event_id, revision_hash=event.revision_hash)
    return envelope


def weather_envelope(station: int, hour: int, values: dict, units: dict | None = None,
                     available_at: str = FETCH):
    _, base = _fixture_envelopes()
    envelope = copy.deepcopy(base)
    envelope.update(
        location_id=f"grid:{station}", station_ids=[f"openaq:{station}"],
        valid_time=timestamp(START + timedelta(hours=hour)),
        values=dict(values), units=dict(units or base["units"]),
        available_at=available_at, collected_at=available_at, ingested_at=available_at,
    )
    event_id, revision, vintage = weather_hashes(
        location_id=envelope["location_id"], model=envelope["model"],
        valid_time=envelope["valid_time"], available_at=envelope["available_at"],
        values=envelope["values"], units=envelope["units"],
        provider_payload=envelope["provider_payload"],
    )
    envelope.update(event_id=event_id, revision_hash=revision, vintage_id=vintage)
    return envelope


def weather_values(station: int, hour: int) -> dict:
    return {
        "temperature_2m": 18 + station + hour * 0.5,
        "relative_humidity_2m": 55 + (hour * 3 + station) % 40,
        "surface_pressure": 1005 + station,
        "wind_speed_10m": round(1.5 + (hour % 5) * 0.7, 2),
        "wind_direction_10m": (hour * 45 + station * 10) % 360,
        "precipitation": None if hour % 4 == 0 else round(0.1 * (hour % 3), 2),
    }


def outbox(stations=3, hours=8):
    rows = []
    for station in range(1, stations + 1):
        for hour in range(hours):
            for sensor in ("a", "b"):
                value = 0 if (station + hour) % 7 == 0 else round(12.5 + station * 4 + hour * 1.25 + (sensor == "b"), 2)
                rows.append({"_id": f"pm-{station}-{sensor}-{hour}", "topic": "air_quality_raw",
                             "key": f"openaq:{station}", "published_at": None,
                             "envelope": pm25_envelope(station, sensor, hour, value)})
            rows.append({"_id": f"wx-{station}-{hour}", "topic": "weather_raw",
                         "key": f"grid:{station}", "published_at": None,
                         "envelope": weather_envelope(station, hour, weather_values(station, hour))})
    return rows


def context(stations=3):
    catalog = {"schema_version": 1, "sensors": [
        {"station_id": f"openaq:{s}", "sensor_id": sensor, "expected_period_seconds": 3600,
         "active_from": None, "active_to": None}
        for s in range(1, stations + 1) for sensor in ("a", "b")
    ]}
    mappings = {"schema_version": 1, "mappings": [
        {"station_id": f"openaq:{s}", "location_id": f"grid:{s}", "model": "gfs_seamless"}
        for s in range(1, stations + 1)
    ]}
    metadata = json.loads((FIXTURES / "metadata.json").read_text())
    metadata["selection_criteria"] = "Synthetic paired-quality test snapshot; not real history."
    return catalog, mappings, metadata


def export(path: Path, stations=3, hours=8) -> dict:
    catalog, mappings, metadata = context(stations)
    return export_snapshot(
        outbox_records(outbox(stations, hours), namespace="paired-test"), path,
        catalog=catalog, mappings=mappings, metadata=metadata,
    )


def config(profile="mixed-30", faults=None, scenarios=(), seed=4043, **experiment):
    return {
        "schema_version": 2,
        "enabled": True,
        "rule_version": "rules-v2",
        "experiment": {
            "seed": seed,
            "injector_version": "injector-v3-multisource",
            "profile": profile,
            "fault_types": list(faults or []),
            "group_scenarios": list(scenarios),
            **experiment,
        },
    }


def payload(envelope) -> bytes:
    return canonical_json(envelope).encode()
