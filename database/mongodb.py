"""The sole MongoDB read/write boundary for air-quality facts and crawl state.

No network polling, sleeping, Kafka publication or scheduling runs in this class.
Use regular collections so observation uniqueness and revision guards are explicit.
"""

import base64
import json
import os
from datetime import UTC, datetime, timedelta

from pymongo import MongoClient, ReturnDocument
from pymongo.errors import CollectionInvalid, DuplicateKeyError

from database.documents import (
    city_document,
    geo_point,
    measurement_document,
    now,
    order_time,
)
from database.scans import SCANNED, scanned_hour
from database.schema import INDEXES, VALIDATORS

PROVIDER_NAMES = {"open-meteo-aq": "Open-Meteo Air Quality", "waqi": "World Air Quality Index"}
from streaming.measurements import digest, timestamp, utc_time

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class MongoDB:
    def __init__(self, uri=None, database=None):
        self.client = MongoClient(
            uri or os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"),
            serverSelectionTimeoutMS=5000,
            tz_aware=True,
            w=1,
            journal=True,
        )
        self.db = self.client[
            database or os.getenv("MONGO_DATABASE", "urban_air_quality")
        ]
        self._charted = None  # stations with a PM2.5 series, read once per client

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self.client.close()

    def ping(self):
        return bool(self.client.admin.command("ping").get("ok"))

    def initialize(self):
        self.client.admin.command("ping")
        for collection, rule in VALIDATORS.items():
            try:
                self.db.create_collection(
                    collection, validator=rule, validationLevel="moderate"
                )
            except CollectionInvalid:
                self.db.command(
                    "collMod", collection, validator=rule, validationLevel="moderate"
                )
        for collection, definitions in INDEXES.items():
            for keys, options in definitions:
                self.db[collection].create_index(keys, **options)
        self.db.control.update_one(
            {"_id": "schema"},
            {
                "$set": {
                    "version": 2,
                    "initialized_at": now(),
                }
            },
            upsert=True,
        )

    # Catalog: no city-sized arrays, no invented cities for null provider locality.
    def save_parameter(self, parameter):
        identity = f"openaq:{parameter['id']}"
        self.db.parameters.update_one(
            {"_id": identity},
            {
                "$set": {
                    "schema_version": 2,
                    "source": "openaq",
                    "source_id": parameter["id"],
                    "name": parameter["name"],
                    "unit": parameter.get("units"),
                    "provider_payload": parameter,
                    "updated_at": now(),
                }
            },
            upsert=True,
        )
        return identity

    def save_station(self, payload, generation=None):
        identity = f"openaq:{payload['id']}"
        city = city_document(payload)
        if city:
            self.db.cities.update_one({"_id": city["_id"]}, {"$set": city}, upsert=True)
        document = {
            "_id": identity,
            "schema_version": 2,
            "source": "openaq",
            "source_id": payload["id"],
            "name": payload.get("name"),
            "country_code": (payload.get("country") or {}).get("code"),
            "city_id": city["_id"] if city else None,
            "locality": payload.get("locality"),
            "timezone": payload.get("timezone"),
            "is_mobile": payload.get("isMobile"),
            "is_monitor": payload.get("isMonitor"),
            "geo": geo_point(payload.get("coordinates")),
            "provider": payload.get("provider"),
            "licenses": payload.get("licenses"),
            "parameter_names": sorted(
                {sensor["parameter"]["name"] for sensor in payload.get("sensors", [])}
            ),
            "provider_payload": payload,
            "catalog_generation": generation,
            "last_seen_at": now(),
        }
        self.db.stations.update_one(
            {"_id": identity},
            {
                "$set": document,
                "$setOnInsert": {"first_seen_at": now()},
            },
            upsert=True,
        )
        for sensor in payload.get("sensors", []):
            self.save_sensor(sensor, document)
        return document

    def save_grid_station(self, payload):
        """A PM2.5 station linked to one city grid point (modeled or a WAQI station).

        The first link wins: a WAQI station nearest to two city points stays mapped to
        the first one, so each station feeds exactly one fused city series.
        """
        lat, lon = payload["latitude"], payload["longitude"]
        document = {
            "_id": payload["station_id"],
            "schema_version": 2,
            "source": payload["source"],
            "source_id": payload["location_id"],
            "name": payload.get("name"),
            "country_code": payload.get("country_code"),
            "city_id": payload.get("city_id"),
            "locality": payload.get("locality"),
            "timezone": payload.get("timezone"),
            "is_mobile": False,
            "is_monitor": not payload.get("is_modeled", True),
            "is_modeled": payload.get("is_modeled", True),
            "geo": geo_point({"latitude": lat, "longitude": lon}),
            "provider": {
                "name": PROVIDER_NAMES.get(payload["source"], payload["source"]),
                "domain": payload.get("domain"),
            },
            "licenses": None,
            "parameter_names": ["pm25"],
            "derived_from_station": payload.get("derived_from_station"),
            "provider_payload": payload,
            "last_seen_at": now(),
        }
        self.db.stations.update_one(
            {"_id": document["_id"]},
            {"$set": document, "$setOnInsert": {"first_seen_at": now()}},
            upsert=True,
        )
        self.db.sensors.update_one(
            {"_id": f"{payload['source']}:{payload['sensor_id']}"},
            {
                "$set": {
                    "schema_version": 2,
                    "source": payload["source"],
                    "source_id": payload["sensor_id"],
                    "station_id": document["_id"],
                    "location_id": payload["location_id"],
                    "country_code": document["country_code"],
                    "city_id": document["city_id"],
                    "name": "pm25 " + str(payload.get("domain")),
                    "parameter": {"name": "pm25", "units": "µg/m³"},
                    "expected_period_seconds": 3600,
                    "provider_payload": payload,
                    "last_seen_at": now(),
                },
                "$setOnInsert": {"first_seen_at": now()},
            },
            upsert=True,
        )
        self.db.station_weather.update_one(
            {"_id": document["_id"]},
            {
                "$setOnInsert": {
                    "schema_version": 2,
                    "station_id": document["_id"],
                    "weather_location_id": payload["location_id"],
                }
            },
            upsert=True,
        )
        return document

    def save_sensor(self, payload, station):
        identity = f"openaq:{payload['id']}"
        self.db.sensors.update_one(
            {"_id": identity},
            {
                "$set": {
                    "schema_version": 2,
                    "source": "openaq",
                    "source_id": payload["id"],
                    "station_id": station["_id"],
                    "location_id": station["source_id"],
                    "country_code": station["country_code"],
                    "city_id": station["city_id"],
                    "name": payload.get("name"),
                    "parameter": payload["parameter"],
                    "provider_payload": payload,
                    "last_seen_at": now(),
                },
                "$setOnInsert": {"first_seen_at": now()},
            },
            upsert=True,
        )
        return identity

    def get_station(self, station_id):
        return self.db.stations.find_one({"_id": station_id, "schema_version": 2})

    def get_sensor(self, sensor_id):
        return self.db.sensors.find_one({"_id": sensor_id, "schema_version": 2})

    @staticmethod
    def _limit(limit):
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be 1..1000")
        return limit

    @staticmethod
    def _filters(**values):
        if any(
            value is not None and not isinstance(value, str)
            for value in values.values()
        ):
            raise ValueError("filters must be strings")
        return {key: value for key, value in values.items() if value is not None}

    def _page(self, collection, query, after=None, limit=100):
        self._limit(limit)
        if after is not None:
            if not isinstance(after, str):
                raise ValueError("after must be a document ID")
            query["_id"] = {"$gt": after}
        rows = list(self.db[collection].find(query).sort("_id", 1).limit(limit + 1))
        return {
            "items": rows[:limit],
            "next_cursor": rows[limit - 1]["_id"] if len(rows) > limit else None,
        }

    def list_cities(self, country_code=None, *, after=None, limit=100):
        return self._page(
            "cities", self._filters(country_code=country_code), after, limit
        )

    def list_stations(
        self, country_code=None, city_id=None, parameter=None, *, after=None, limit=100
    ):
        query = {
            "schema_version": 2,
            **self._filters(
                country_code=country_code, city_id=city_id, parameter_names=parameter
            ),
        }
        return self._page("stations", query, after, limit)

    def list_sensors(self, station_id=None, parameter=None, *, after=None, limit=100):
        return self._page(
            "sensors",
            {
                "schema_version": 2,
                **self._filters(station_id=station_id, **{"parameter.name": parameter}),
            },
            after,
            limit,
        )

    def iter_sensors(self):
        return (
            self.db.sensors.find({"schema_version": 2}).sort("_id", 1).batch_size(500)
        )

    def iter_parameters(self):
        return self.db.parameters.find({"schema_version": 2}).sort("source_id", 1)

    # Facts: revision history is immutable; guards make retries and stale writes safe.
    def _replace_if_newer(self, collection, identity, document, ordering):
        comparison = {"$lt": [{"$ifNull": ["$" + ordering, ""]}, document[ordering]]}
        self.db[collection].update_one(
            {"_id": identity},
            [
                {
                    "$replaceWith": {
                        "$cond": [
                            comparison,
                            {"$literal": {**document, "_id": identity}},
                            "$$ROOT",
                        ]
                    }
                }
            ],
            upsert=True,
        )

    def save_measurement(self, envelope):
        document = measurement_document(envelope)
        revision_id = digest([document["event_id"], document["revision_hash"]])
        revision = {**document, "_id": revision_id}
        self.db.measurement_revisions.update_one(
            {"_id": revision_id},
            {
                "$setOnInsert": revision,
            },
            upsert=True,
        )
        self._replace_if_newer(
            "measurements", document["_id"], document, "revision_order"
        )
        # Correcting an older hour must not displace the latest observation.
        latest = {
            **document,
            "latest_order": order_time(document["period_end"])
            + ":"
            + document["revision_order"],
        }
        self._replace_if_newer(
            "latest_measurements", document["sensor_id"], latest, "latest_order"
        )
        return document["event_id"]

    def get_latest(self, station_id, parameter=None, limit=100):
        self._limit(limit)
        return list(
            self.db.latest_measurements.find(
                self._filters(station_id=station_id, parameter=parameter)
            )
            .sort("sensor_id", 1)
            .limit(limit)
        )

    def get_source_latest(self, station_id, parameter=None, limit=100):
        self._limit(limit)
        return list(
            self.db.source_latest.find(
                self._filters(station_id=station_id, parameter=parameter)
            )
            .sort([("observed_at", -1), ("_id", 1)])
            .limit(limit)
        )

    def get_measurements(
        self,
        station_id,
        start,
        end,
        *,
        sensor_id=None,
        parameter=None,
        cursor=None,
        limit=100,
    ):
        self._limit(limit)
        if (
            not isinstance(start, datetime)
            or not isinstance(end, datetime)
            or not start.tzinfo
            or not end.tzinfo
        ):
            raise ValueError("start/end must be timezone-aware datetimes")
        if not start < end or end - start > timedelta(days=90):
            raise ValueError("measurement range must be positive and at most 90 days")
        query = {
            **self._filters(
                station_id=station_id, sensor_id=sensor_id, parameter=parameter
            ),
            "period_end": {"$gte": start, "$lt": end},
        }
        if cursor:
            try:
                time_value, identity = json.loads(
                    base64.urlsafe_b64decode(cursor.encode())
                )
                if not isinstance(identity, str):
                    raise ValueError("invalid cursor ID")
                after = utc_time(time_value, "cursor")
            except (ValueError, TypeError, UnicodeError) as error:
                raise ValueError("invalid measurement cursor") from error
            query["$or"] = [
                {"period_end": {"$gt": after}},
                {"period_end": after, "_id": {"$gt": identity}},
            ]
        rows = list(
            self.db.measurements.find(query)
            .sort([("period_end", 1), ("_id", 1)])
            .limit(limit + 1)
        )
        token = None
        if len(rows) > limit:
            last = rows[limit - 1]
            token = base64.urlsafe_b64encode(
                json.dumps([timestamp(last["period_end"]), last["_id"]]).encode()
            ).decode()
        return {"items": rows[:limit], "next_cursor": token}

    def get_revisions(self, event_id, limit=100):
        self._limit(limit)
        return list(
            self.db.measurement_revisions.find(self._filters(event_id=event_id))
            .sort("revision_order", 1)
            .limit(limit)
        )

    def save_latest_snapshot(
        self,
        payload,
        parameter,
        collected_at,
        response_id,
        *,
        collection="source_latest",
        track_dispatch=True,
    ):
        if collection not in ("source_latest", "collector_latest"):
            raise ValueError("invalid snapshot collection")
        sensor_id = f"openaq:{payload['sensorsId']}"
        observed = utc_time(payload["datetime"]["utc"], "latest.datetime")
        fingerprint = digest(payload)
        previous = self.db[collection].find_one({"_id": sensor_id})
        order = (
            order_time(observed) + ":" + order_time(collected_at) + ":" + fingerprint
        )
        changed = previous is None or (
            order >= previous["snapshot_order"]
            and fingerprint != previous["payload_hash"]
        )
        document = {
            "_id": sensor_id,
            "schema_version": 2,
            "source": "openaq",
            "sensor_id": sensor_id,
            "station_id": f"openaq:{payload['locationsId']}",
            "parameter": parameter["name"],
            "unit": parameter.get("units"),
            "value": payload["value"],
            "observed_at": observed,
            "collected_at": collected_at,
            "snapshot_order": order,
            "payload_hash": fingerprint,
            "provider_payload": payload,
            "raw_response_id": response_id,
            "details_pending": track_dispatch
            and (changed or bool(previous and previous.get("details_pending"))),
        }
        self._replace_if_newer(collection, sensor_id, document, "snapshot_order")
        return document["details_pending"]

    def save_scanned_hour(self, envelope):
        """Keep one scanned hourly value of a station that has a PM2.5 series.

        The other stations of the global scan are not on the map: keeping them would
        cost ten times the writes for values nobody can open.
        """
        if self._charted is None:
            self._charted = set(self.db.latest_measurements.distinct("station_id"))
        if envelope["station_id"] not in self._charted:
            return None
        document = scanned_hour(
            station_id=envelope["station_id"],
            sensor_id=f"openaq:{envelope['provider_payload']['sensorsId']}",
            parameter=envelope["parameter"],
            unit=envelope["unit"],
            value=envelope["value"],
            observed_at=utc_time(envelope["observed_at"], "observed_at"),
            collected_at=utc_time(envelope["collected_at"], "collected_at"),
        )
        if document is not None:
            self._replace_if_newer(SCANNED, document["_id"], document, "scan_order")
        return document

    def mark_latest_dispatched(self, sensor_id, payload, *, collection="source_latest"):
        if collection not in ("source_latest", "collector_latest"):
            raise ValueError("invalid snapshot collection")
        self.db[collection].update_one(
            {"_id": sensor_id, "payload_hash": digest(payload)},
            {"$set": {"details_pending": False}},
        )

    def save_manual_weather_location(self, location):
        self.db.weather_locations.update_one(
            {"_id": location["location_id"]},
            {
                "$set": {
                    "schema_version": 2,
                    "latitude": location["latitude"],
                    "longitude": location["longitude"],
                }
            },
            upsert=True,
        )

    def save_weather_location(self, station, precision=2):
        if not station.get("geo") or station.get("is_mobile") is not False:
            return None
        lon, lat = station["geo"]["coordinates"]
        # Explicit grid of requested coordinates; never label this as a real city center.
        lat, lon = round(lat, precision), round(lon, precision)
        identity = "open-meteo:" + digest([lat, lon])
        self.db.weather_locations.update_one(
            {"_id": identity},
            {
                "$set": {
                    "schema_version": 2,
                    "latitude": lat,
                    "longitude": lon,
                    "coordinate_precision": precision,
                    "updated_at": now(),
                }
            },
            upsert=True,
        )
        self.db.station_weather.update_one(
            {"_id": station["_id"]},
            {
                "$set": {
                    "schema_version": 2,
                    "station_id": station["_id"],
                    "weather_location_id": identity,
                }
            },
            upsert=True,
        )
        return identity

    def get_weather_location(self, location_id):
        document = self.db.weather_locations.find_one({"_id": location_id})
        return (
            {**document, "location_id": location_id, "station_ids": []}
            if document
            else None
        )

    def get_weather_location_for_station(self, station_id):
        mapping = self.db.station_weather.find_one({"_id": station_id})
        if mapping is None:
            return None
        location = self.get_weather_location(mapping["weather_location_id"])
        if location is not None:
            location["station_ids"] = [station_id]
        return location

    def save_weather(self, envelope):
        self.db.weather_vintages.update_one(
            {"_id": envelope["vintage_id"]},
            {
                "$setOnInsert": {
                    **envelope,
                    "schema_version": 2,
                    "valid_time": utc_time(envelope["valid_time"], "valid_time"),
                    "available_at": utc_time(envelope["available_at"], "available_at"),
                    "collected_at": utc_time(envelope["collected_at"], "collected_at"),
                    "ingested_at": utc_time(envelope["ingested_at"], "ingested_at"),
                }
            },
            upsert=True,
        )

    def get_weather(
        self, location_id, start, end, *, model=None, available_before=None, limit=100
    ):
        self._limit(limit)
        if (
            not start.tzinfo
            or not end.tzinfo
            or not start < end
            or end - start > timedelta(days=90)
        ):
            raise ValueError(
                "weather range must be aware, positive, and at most 90 days"
            )
        query = {
            **self._filters(location_id=location_id, model=model),
            "valid_time": {"$gte": start, "$lt": end},
        }
        if available_before is not None:
            if not available_before.tzinfo:
                raise ValueError("available_before must include a timezone")
            query["available_at"] = {"$lte": available_before}
        return list(
            self.db.weather_vintages.find(query)
            .sort([("valid_time", 1), ("available_at", -1)])
            .limit(limit)
        )

    # Raw capture/outbox are deliberately separate from source facts.
    def capture_response(self, response):
        self.db.raw_responses.insert_one(
            {
                "_id": response.request_id,
                "schema_version": 2,
                "source": response.source,
                "url": response.url,
                "params": response.params,
                "collected_at": response.collected_at,
                "collected_at_iso": timestamp(response.collected_at),
                "body": response.body,
                "headers": response.headers,
                "context": response.context,
                "staged_at": None if response.context else now(),
            }
        )

    def pending_responses(self, source=None):
        query = {"staged_at": None, "context": {"$ne": None}}
        if source:
            query["source"] = source
        return self.db.raw_responses.find(query).sort("collected_at", 1)

    def iter_raw_responses(self, kind=None, limit=0):
        """Read captured responses in capture order (read-only, for re-derivation)."""
        query = {"context.kind": kind} if kind else {}
        cursor = self.db.raw_responses.find(query).sort([("collected_at", 1), ("_id", 1)])
        return cursor.limit(limit).batch_size(200) if limit else cursor.batch_size(200)

    def finish_response(self, request_id):
        self.db.raw_responses.update_one(
            {"_id": request_id}, {"$set": {"staged_at": now()}}
        )

    def enqueue(self, request_id, index, topic, key, envelope):
        identity = digest({"request_id": request_id, "index": index})
        self.db.collector_outbox.update_one(
            {"_id": identity},
            {
                "$setOnInsert": {
                    "schema_version": 2,
                    "topic": topic,
                    "key": key,
                    "envelope": envelope,
                    "event_id": envelope.get("event_id"),
                    "revision_hash": envelope.get("revision_hash"),
                    "raw_response_id": request_id,
                    "created_at": now(),
                    "published_at": None,
                }
            },
            upsert=True,
        )

    def iter_outbox_with_flag(self, topic, flag):
        """Unpublished outbox rows of ``topic`` whose envelope carries ``flag``."""
        return (
            self.db.collector_outbox.find(
                {"topic": topic, "published_at": None, "envelope.source_flags": flag}
            )
            .sort("_id", 1)
            .batch_size(500)
        )

    def replace_unpublished_envelopes(self, replacements, *, repair):
        """Swap envelopes of rows that are still unpublished and unchanged.

        ``replacements`` are ``(identity, old_revision_hash, envelope)``. A row that
        was published or changed since it was read is left alone. Returns the
        number of rows replaced.
        """
        from pymongo import UpdateOne

        operations = [
            UpdateOne(
                {
                    "_id": identity,
                    "published_at": None,
                    "revision_hash": old_revision,
                },
                {
                    "$set": {
                        "envelope": envelope,
                        "event_id": envelope.get("event_id"),
                        "revision_hash": envelope.get("revision_hash"),
                        "repair": repair,
                        "repaired_at": now(),
                    }
                },
            )
            for identity, old_revision, envelope in replacements
        ]
        if not operations:
            return 0
        return self.db.collector_outbox.bulk_write(operations, ordered=False).modified_count

    def pending_outbox(self, limit=1000):
        self._limit(limit)
        return (
            self.db.collector_outbox.find({"published_at": None})
            .sort([("created_at", 1), ("_id", 1)])
            .limit(limit)
        )

    def acknowledge_outbox(self, identity, topic, partition, offset):
        self.db.collector_outbox.update_one(
            {"_id": identity},
            {
                "$set": {
                    "published_at": now(),
                    "broker": {
                        "topic": topic,
                        "partition": partition,
                        "offset": offset,
                    },
                }
            },
        )

    def progress(self, key):
        return self.db.control.find_one({"_id": key})

    def record_stream_rejection(self, record, error):
        identity = digest([record["topic"], record["partition"], record["offset"]])
        self.db.stream_rejections.update_one(
            {"_id": identity},
            {
                "$setOnInsert": {
                    "schema_version": 2,
                    "topic": record["topic"],
                    "partition": record["partition"],
                    "offset": record["offset"],
                    "broker_timestamp": record.get("timestamp"),
                    "key": bytes(record["key"])
                    if record.get("key") is not None
                    else None,
                    "value": bytes(record["value"])
                    if isinstance(record.get("value"), (bytes, bytearray))
                    else record.get("value"),
                    "error": error,
                    "processed_at": now(),
                }
            },
            upsert=True,
        )

    def complete_stream_batch(self, query_name, batch_id, offsets):
        self.db.control.update_one(
            {"_id": "stream:" + query_name},
            {"$set": {"batch_id": batch_id, "offsets": offsets, "completed_at": now()}},
            upsert=True,
        )

    # Experiment-only quality collections; see database.quality_schema.
    def initialize_quality(self):
        """Create the quality collections in a dedicated experiment database.

        Refuses live database names and any database that already holds live
        collections. A newer recorded quality schema is not downgraded.
        """
        from database import quality_schema as quality

        quality.check_experiment_database(self.db.name)
        self.client.admin.command("ping")
        live = set(self.db.list_collection_names()) & set(quality.LIVE_MARKER_COLLECTIONS)
        if live:
            raise ValueError(
                f"{self.db.name!r} holds live collections ({', '.join(sorted(live))}); "
                "use a separate experiment database"
            )
        recorded = self.db.control.find_one({"_id": "quality_schema"}) or {}
        if recorded.get("version", 0) > quality.QUALITY_SCHEMA_VERSION:
            raise ValueError(
                f"quality schema {recorded['version']} is newer than this code "
                f"({quality.QUALITY_SCHEMA_VERSION})"
            )
        for collection, rule in quality.VALIDATORS.items():
            try:
                self.db.create_collection(
                    collection, validator=rule, validationLevel="strict"
                )
            except CollectionInvalid:
                self.db.command(
                    "collMod", collection, validator=rule, validationLevel="strict"
                )
        for collection, definitions in quality.INDEXES.items():
            for keys, options in definitions:
                self.db[collection].create_index(keys, **options)
        self.db.control.update_one(
            {"_id": "quality_schema"},
            {
                "$set": {"version": quality.QUALITY_SCHEMA_VERSION, "updated_at": now()},
                "$setOnInsert": {"initialized_at": now()},
            },
            upsert=True,
        )

    @staticmethod
    def _insert_once(collection, document):
        """Insert unless the ``_id`` exists; return the stored document."""
        fields = {key: value for key, value in document.items() if key != "_id"}
        return collection.find_one_and_update(
            {"_id": document["_id"]},
            {"$setOnInsert": fields},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )

    def save_quality_decision(self, document):
        """Keep the first decision for a delivery; return what is stored.

        The caller compares the returned ``payload_sha256`` to detect a conflicting
        redelivery. A retried write is a no-op.
        """
        return self._insert_once(self.db.quality_decisions, document)

    def save_quality_receipt(self, document):
        """Record one Kafka record carrying a delivery; retries are no-ops."""
        return self._insert_once(self.db.quality_receipts, document)

    def record_quality_rejection(self, document):
        return self._insert_once(self.db.quality_rejections, document)

    def iter_quality_decisions(self, run_id, rule_version):
        return self.db.quality_decisions.find(
            {"run_id": run_id, "rule_version": rule_version}
        ).sort([("scheduled_release_index", 1), ("_id", 1)])

    def iter_quality_receipts(self, run_id, rule_version):
        return self.db.quality_receipts.find(
            {"run_id": run_id, "rule_version": rule_version}
        ).sort([("delivery_id", 1), ("_id", 1)])

    def iter_quality_rejections(self, run_id, rule_version):
        return self.db.quality_rejections.find(
            {"run_id": run_id, "rule_version": rule_version}
        ).sort("_id", 1)

    def complete_quality_batch(self, query_name, batch_id, offsets, counts):
        """Record the last finished micro-batch and its outcome counts.

        Counts are per batch (``$set``), so a retried batch does not double them.
        Durable totals come from the quality collections themselves.
        """
        self.db.control.update_one(
            {"_id": "stream:" + query_name},
            {
                "$set": {
                    "batch_id": batch_id,
                    "offsets": offsets,
                    "counts": {key: int(value) for key, value in counts.items()},
                    "completed_at": now(),
                }
            },
            upsert=True,
        )

    def set_state(self, key, **fields):
        self.db.control.update_one(
            {"_id": key}, {"$set": {**fields, "updated_at": now()}}, upsert=True
        )

    def complete(self, key, until, **details):
        self.db.control.update_one(
            {"_id": key},
            {
                "$max": {"completed_until": until},
                "$set": {
                    "updated_at": now(),
                    **details,
                },
            },
            upsert=True,
        )

    # Persistent request reservations: the caller decides whether/when to wait.
    def reserve_budget(self, scope, limits, units=1, current=None):
        current = current or now()
        try:
            self.db.api_budgets.update_one(
                {"_id": scope},
                {
                    "$setOnInsert": {
                        "version": 0,
                        "requests": [],
                        "blocked_until": EPOCH,
                    }
                },
                upsert=True,
            )
        except DuplicateKeyError:
            pass
        budget = self.db.api_budgets.find_one({"_id": scope})
        maximum_window = max(window for window, _ in limits)
        stamps = [
            stamp
            for stamp in budget["requests"]
            if stamp > current - timedelta(seconds=maximum_window)
        ]
        resume = budget["blocked_until"]
        for window, maximum in limits:
            if units > maximum:
                raise ValueError("request cost exceeds the configured API budget")
            recent = [
                stamp for stamp in stamps if stamp > current - timedelta(seconds=window)
            ]
            if len(recent) + units > maximum:
                resume = max(
                    resume,
                    recent[len(recent) + units - maximum - 1]
                    + timedelta(seconds=window),
                )
        if resume > current:
            return (resume - current).total_seconds() + 0.05
        result = self.db.api_budgets.update_one(
            {"_id": scope, "version": budget["version"]},
            {
                "$set": {"requests": sorted(stamps + [current] * units)},
                "$inc": {"version": 1},
            },
        )
        return None if result.modified_count else 0

    def defer_budget(self, scope, seconds):
        self.db.api_budgets.update_one(
            {"_id": scope},
            {
                "$max": {
                    "blocked_until": now() + timedelta(seconds=max(seconds, 0)),
                },
                "$inc": {"version": 1},
            },
        )

    # Durable jobs: leases prevent duplicate workers; generations retain in-flight triggers.
    def ensure_job(self, identity, source, kind, payload, priority=10, enabled=True):
        self.db.collector_jobs.update_one(
            {"_id": identity},
            {
                "$setOnInsert": {
                    "schema_version": 2,
                    "source": source,
                    "kind": kind,
                    "enabled": bool(enabled),
                    "priority": priority,
                    "next_run_at": now(),
                    "lease_until": EPOCH,
                    "owner": None,
                    "generation": 0,
                    "failures": 0,
                    "checkpoint": {},
                    "created_at": now(),
                },
                "$set": {"payload": payload},
            },
            upsert=True,
        )

    def request_job(self, identity, priority=20):
        self.db.collector_jobs.update_one(
            {"_id": identity, "enabled": True},
            {
                "$min": {"next_run_at": now()},
                "$inc": {"generation": 1},
                "$set": {"priority": priority},
            },
        )

    def reconcile_enabled_jobs(self, *, source, kinds, keep_ids, priority=None):
        """Enable jobs in ``keep_ids`` and disable all other jobs of those kinds."""
        keep_list = sorted(set(keep_ids))
        kind_list = list(kinds)
        enabled_count = 0
        if keep_list:
            enable_set = {"enabled": True}
            if priority is not None:
                enable_set["priority"] = priority
            enabled_result = self.db.collector_jobs.update_many(
                {
                    "source": source,
                    "kind": {"$in": kind_list},
                    "_id": {"$in": keep_list},
                },
                {"$set": enable_set},
            )
            enabled_count = enabled_result.modified_count
        disabled_filter = {
            "source": source,
            "kind": {"$in": kind_list},
            "enabled": True,
        }
        if keep_list:
            disabled_filter["_id"] = {"$nin": keep_list}
        disabled_result = self.db.collector_jobs.update_many(
            disabled_filter,
            {"$set": {"enabled": False}},
        )
        return {"enabled": enabled_count, "disabled": disabled_result.modified_count}

    def claim_job(self, source, owner, lease_seconds=120, kinds=None):
        current = now()
        query = {
            "source": source,
            "enabled": True,
            "next_run_at": {"$lte": current},
            "lease_until": {"$lte": current},
        }
        if kinds:
            query["kind"] = {"$in": list(kinds)}
        return self.db.collector_jobs.find_one_and_update(
            query,
            {
                "$set": {
                    "owner": owner,
                    "lease_until": current + timedelta(seconds=lease_seconds),
                    "started_at": current,
                }
            },
            sort=[("priority", -1), ("next_run_at", 1), ("_id", 1)],
            return_document=ReturnDocument.AFTER,
        )

    def set_job_priority(self, source, kind, priority):
        self.db.collector_jobs.update_many(
            {"source": source, "kind": kind}, {"$set": {"priority": priority}}
        )

    def release_job(self, job):
        self.db.collector_jobs.update_one(
            {"_id": job["_id"], "owner": job["owner"]},
            {
                "$set": {
                    "owner": None,
                    "lease_until": EPOCH,
                    "next_run_at": now(),
                }
            },
        )

    def renew_job(self, identity, owner, lease_seconds=120):
        result = self.db.collector_jobs.update_one(
            {"_id": identity, "owner": owner, "lease_until": {"$gt": now()}},
            {
                "$set": {
                    "lease_until": now() + timedelta(seconds=lease_seconds),
                }
            },
        )
        return bool(result.matched_count)

    def checkpoint_job(self, job, checkpoint):
        result = self.db.collector_jobs.update_one(
            {"_id": job["_id"], "owner": job["owner"], "lease_until": {"$gt": now()}},
            {"$set": {"checkpoint": checkpoint}},
        )
        if not result.matched_count:
            raise RuntimeError("job lease lost before checkpoint")

    def finish_job(self, job, next_run_at, checkpoint=None, error=None):
        current = now()
        updates = {
            "owner": None,
            "lease_until": EPOCH,
            "last_finished_at": current,
            "last_error": error,
            "failures": job["failures"] + 1 if error else 0,
        }
        if checkpoint is not None:
            updates["checkpoint"] = checkpoint
        if not error:
            updates["last_success_at"] = current
        updates["next_run_at"] = {
            "$cond": [
                {"$gt": ["$generation", job["generation"]]},
                current,
                next_run_at,
            ]
        }
        priority = {
            "$cond": [
                {"$gt": ["$generation", job["generation"]]},
                "$priority",
                10 if job["kind"] == "sensor" else job["priority"],
            ]
        }
        result = self.db.collector_jobs.update_one(
            {"_id": job["_id"], "owner": job["owner"], "lease_until": {"$gt": current}},
            [
                {
                    "$set": {
                        **{
                            key: {"$literal": value}
                            for key, value in updates.items()
                            if key != "next_run_at"
                        },
                        "next_run_at": updates["next_run_at"],
                        "priority": priority,
                    }
                }
            ],
        )
        return bool(result.matched_count)

    def status(self):
        current = now()
        counts = {
            name: self.db[name].count_documents({})
            for name in (
                "cities",
                "stations",
                "sensors",
                "measurements",
                "measurement_revisions",
                "source_latest",
                "weather_locations",
                "weather_vintages",
            )
        }
        return {
            "database": self.db.name,
            "schema_version": 2,
            "counts": counts,
            "pending_records": self.db.collector_outbox.count_documents(
                {"published_at": None}
            ),
            "unstaged_responses": self.db.raw_responses.count_documents(
                {"staged_at": None, "context": {"$ne": None}}
            ),
            "jobs": list(
                self.db.collector_jobs.aggregate(
                    [
                        {
                            "$group": {
                                "_id": {"source": "$source", "kind": "$kind"},
                                "total": {"$sum": 1},
                                "due": {
                                    "$sum": {
                                        "$cond": [
                                            {
                                                "$and": [
                                                    "$enabled",
                                                    {"$lte": ["$next_run_at", current]},
                                                ]
                                            },
                                            1,
                                            0,
                                        ]
                                    }
                                },
                                "oldest_due_at": {"$min": "$next_run_at"},
                                "failures": {
                                    "$sum": {"$cond": [{"$gt": ["$failures", 0]}, 1, 0]}
                                },
                            }
                        }
                    ]
                )
            ),
            "catalog": self.progress("catalog:openaq"),
        }

    def iter_outbox_envelopes(self):
        return self.db.collector_outbox.find(
            {}, {"envelope": 1, "topic": 1, "key": 1}
        ).batch_size(500)

    def iter_catalog_stations(self):
        return self.db.stations.find({}).batch_size(500)

    def iter_legacy_stations(self):
        return self.db.stations.find(
            {"schema_version": {"$ne": 2}, "metadata": {"$type": "object"}}
        ).batch_size(500)
