"""Small synthetic archive inputs for the batch tests (interface B rows)."""

import copy
import hashlib
from datetime import UTC, datetime, timedelta

from paired_support import START, payload, pm25_envelope, weather_envelope, weather_values

from models import canonical_json, timestamp
from streaming.quality.contracts import build_wrapper, sha256_hex
from streaming.quality.contracts_v2 import MODE_TOPICS, build_wrapper_v2

EPOCH = "epoch-1"
BROKER_TIME = datetime(2026, 1, 3, 1, 30, tzinfo=UTC)


def hour(n):
    return START + timedelta(hours=n)


def pm25(station, sensor, n, value, *, collected=0, **options):
    """PM2.5 payload; ``collected`` is minutes after the base fetch time."""
    envelope = copy.deepcopy(pm25_envelope(station, sensor, n, value, **options))
    at = timestamp(datetime(2026, 1, 3, tzinfo=UTC) + timedelta(minutes=collected))
    envelope.update(collected_at=at, ingested_at=at)
    return payload(envelope)


def weather(station, n, values=None, *, available=0, units=None):
    at = timestamp(datetime(2026, 1, 3, tzinfo=UTC) + timedelta(minutes=available))
    return payload(weather_envelope(
        station, n, values or weather_values(station, n), units, available_at=at))


def record(topic, offset, value, *, partition=0, dataset="live", run_id="live"):
    return {
        "dataset": dataset, "run_id": run_id, "topic": topic, "topic_epoch": EPOCH,
        "partition": partition, "offset": offset, "key": None, "value": value, "headers": [],
        "kafka_timestamp": BROKER_TIME, "captured_at": BROKER_TIME,
        "value_sha256": None if value is None else hashlib.sha256(value).hexdigest(),
    }


def live(air=(), wx=(), other=()):
    """Live records, one partition per topic, offsets in list order."""
    return [
        record(topic, offset, value)
        for topic, values in (
            ("air_quality_raw", air), ("weather_raw", wx), ("source_catalog", other))
        for offset, value in enumerate(values)
    ]


def wrapped(run_id, items, *, version=2, mode="noisy", foreign=()):
    """Experiment records; ``items`` are ``(delivery_id, source topic, payload)``."""
    topic = MODE_TOPICS[mode] if version == 2 else "quality_replay_raw"
    result = []
    for offset, (delivery, source, data) in enumerate(items):
        common = dict(
            run_id="another-run" if delivery in foreign else run_id, delivery_id=delivery,
            original_topic=source, payload=data, scheduled_release_index=offset,
            source_record_ref={"snapshot_sha256": sha256_hex(b"s"), "record_number": 1},
        )
        wrapper = (
            build_wrapper_v2(comparison_id="c", mode=mode, original_key=None, **common)
            if version == 2 else build_wrapper(original_key=None, **common)
        )
        result.append(record(topic, offset, canonical_json(wrapper).encode(),
                             dataset="experiment", run_id=run_id))
    return result


def cutoff_ranges(records):
    ranges = {}
    for r in records:
        key = r["topic"], r["topic_epoch"], r["partition"]
        low, high = ranges.get(key, (r["offset"], r["offset"]))
        ranges[key] = min(low, r["offset"]), max(high, r["offset"])
    return [
        {"topic": t, "topic_epoch": e, "partition": p, "start_offset": low, "end_offset": high}
        for (t, e, p), (low, high) in sorted(ranges.items())
    ]


def cutoff_document(records, files, *, manifest_id="m1"):
    return {
        "schema_version": 1, "dataset": records[0]["dataset"], "run_id": records[0]["run_id"],
        "manifest_id": manifest_id, "manifest_sha256": sha256_hex(manifest_id.encode()),
        "cutoff": cutoff_ranges(records), "files": files,
    }


def catalog(stations=(1,), sensors=("a", "b"), cadence=3600, **bounds):
    return {"schema_version": 1, "sensors": [
        {"station_id": f"openaq:{s}", "sensor_id": sensor, "expected_period_seconds": cadence,
         "active_from": None, "active_to": None, **bounds}
        for s in stations for sensor in sensors
    ]}


def mappings(stations=(1,)):
    return {"schema_version": 1, "mappings": [
        {"station_id": f"openaq:{s}", "location_id": f"grid:{s}", "model": "gfs_seamless"}
        for s in stations
    ]}


def rich_live():
    """Corrections, quarantines, repairs, unsupported records, duplicates of content."""
    air = []
    for n in range(30):
        for sensor in ("a", "b"):
            air.append(pm25(1, sensor, n, 40.0 if n in (10, 11, 12, 13) else 10.0 + (n * 7) % 5 + (sensor == "b")))
        air.append(pm25(2, "a", n, 900.0 if n == 20 else 12.5 + n % 3, unit="mg/m3" if n == 4 else "µg/m³"))
    air += [
        pm25(1, "a", 5, None, collected=10), pm25(1, "b", 5, -3, collected=10),  # hour -> null
        pm25(1, "a", 6, None, collected=10),                                      # one sensor left
        pm25(1, "a", 7, 99.0, collected=-60),                                     # older: loses
        pm25(2, "a", 8, None, collected=10), pm25(2, "a", 8, 50.0, collected=20),  # null then back
        pm25(1, "a", 0, 10.0), b"{broken", b"\xff", None,
        # A numeric string; only the envelope value (last), not the provider payload.
        b'"value":"5.0"'.join(pm25(1, "a", 30, 5.0).rsplit(b'"value":5.0', 1)),
    ]
    values = {"temperature_2m": 20, "relative_humidity_2m": 150, "surface_pressure": 1000,
              "wind_speed_10m": 2, "wind_direction_10m": 360, "precipitation": None}
    wx = [weather(s, n) for s in (1, 2) for n in range(6)]
    wx += [weather(1, 2, values, available=30), weather(1, 2, values, available=30), b"[]",
           weather(1, 3, {k: None for k in values}, available=60)]
    return live(air, wx, [b"{}"])
