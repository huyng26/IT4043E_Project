"""Fill ``scanned_hours`` from latest-value records the collector outbox still holds.

    python -m database.backfill_scans --since 2026-12-21T00:00Z

Hours that are already stored are left alone, so it is safe to repeat and to run
beside the speed job. Prints one JSON summary.
"""

import argparse
import json
import os
from datetime import UTC, datetime, timedelta

from pymongo import UpdateOne

from database.mongodb import MongoDB
from database.scans import SCANNED, scanned_hour
from streaming.measurements import utc_time

STEP = timedelta(hours=6)
FIELDS = ("station_id", "parameter", "unit", "value", "observed_at", "collected_at",
          "provider_payload.sensorsId")


def documents(outbox, stations, start, end):
    """The newest scanned document per sensor and hour among one publication window."""
    newest = {}
    query = {"published_at": {"$gte": start, "$lt": end}, "topic": "air_quality_latest"}
    for row in outbox.find(query, {f"envelope.{name}": 1 for name in FIELDS}):
        envelope = row["envelope"]
        if envelope.get("station_id") not in stations or "observed_at" not in envelope:
            continue
        document = scanned_hour(
            station_id=envelope["station_id"],
            sensor_id=f"openaq:{envelope['provider_payload']['sensorsId']}",
            parameter=envelope["parameter"], unit=envelope["unit"], value=envelope["value"],
            observed_at=utc_time(envelope["observed_at"], "observed_at"),
            collected_at=utc_time(envelope["collected_at"], "collected_at"))
        if document is None:
            continue
        known = newest.get(document["_id"])
        if known is None or document["scan_order"] > known["scan_order"]:
            newest[document["_id"]] = document
    return list(newest.values())


def backfill(repository, outbox, since, until):
    stations = set(repository.db.latest_measurements.distinct("station_id"))
    summary = {"event": "scan_backfill", "found": 0, "added": 0}
    while since < until:
        found = documents(outbox, stations, since, min(since + STEP, until))
        if found:
            result = repository.db[SCANNED].bulk_write([UpdateOne(
                {"_id": d["_id"]}, {"$setOnInsert": d}, upsert=True) for d in found], ordered=False)
            summary["added"] += result.upserted_count
        summary["found"] += len(found)
        since += STEP
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", required=True, type=datetime.fromisoformat)
    since = parser.parse_args().since
    since = since.replace(tzinfo=UTC) if since.tzinfo is None else since
    with MongoDB() as repository:
        repository.initialize()
        outbox = repository.client[os.environ["MONGO_COLLECTOR_DATABASE"]].collector_outbox
        print(json.dumps(backfill(repository, outbox, since, datetime.now(UTC))))


if __name__ == "__main__":
    main()
