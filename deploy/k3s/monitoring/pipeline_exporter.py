#!/usr/bin/env python3
"""Prometheus exporter for what only this pipeline knows (standard library + pymongo).

    urban_air_archive_next_offset{topic,partition}   next offset the raw archiver needs
    urban_air_speed_next_offset{topic,partition}     next offset the speed query reads
    urban_air_mongo_documents{database,collection}   estimated documents per collection
    urban_air_dirty_keys                             product keys waiting for recomputation
    urban_air_speed_batches_latest_timestamp_seconds creation time of the newest speed_batches document
    urban_air_hdfs_*                                 HDFS capacity, blocks, files, DataNodes, safe mode
    urban_air_mongo_{data,storage,index}_bytes       MongoDB storage sizes per database
    urban_air_{cities,stations,models,predictions}_total / _stations_with_latest / _stream_rejections_total
    urban_air_latest_measurements_by_parameter       live latest measurement count per pollutant
    urban_air_latest_{event,collected}_timestamp_seconds freshness of latest_measurements
    urban_air_station_pm25_latest_timestamp_seconds   latest live PM2.5 period end on the map
    urban_air_collector_{outbox_pending,jobs}        collector queue and job health
    urban_air_api_budget_{requests,blocked_seconds}  provider rate-budget state
    urban_air_exporter_source_up{source}             1 when that source answered

Grafana subtracts offsets from kafka-exporter's ``kafka_topic_partition_current_offset`` to draw
lag. Spark Structured Streaming and the archiver do not commit offsets to Kafka consumer
groups, so their positions come from HDFS: the speed query's checkpoint (``offsets/<n>`` of the
newest completed batch) and the archiver's newest manifest, both through WebHDFS. Read-only:
it uses the mongo-reader credentials and only issues GET/read queries.

The two parsing functions mirror deploy/k3s/scripts/offset_lag.py (a ConfigMap cannot include
files from outside its kustomization); tests/test_deploy.py checks that they agree.
"""

from datetime import datetime, timezone
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

WEBHDFS = os.getenv("WEBHDFS_URL", "http://hdfs-namenode:9870").rstrip("/")
ARCHIVE_MANIFESTS = os.getenv("ARCHIVE_MANIFESTS", "/urban-air/archive-manifests/live/live")
# Keep this in sync with STREAMING_CHECKPOINT_LOCATION in deploy/k3s/spark-speed.yaml.
SPEED_CHECKPOINT = os.getenv("SPEED_CHECKPOINT", "/urban-air/checkpoints/speed/live/live/v2")
DATABASES = [
    os.getenv("MONGO_DATABASE", "urban_air_quality"),
    os.getenv("MONGO_COLLECTOR_DATABASE", "urban_air_quality_collector"),
    os.getenv("QUALITY_MONGO_DATABASE", "urban_air_quality_quality"),
]
CACHE_SECONDS = float(os.getenv("CACHE_SECONDS", "15"))
STATION_MAP_LIMIT = 250
STATION_MAP_CANDIDATES = 500
STATION_MAP_QUERY_MS = 1500


def parse_checkpoint_offsets(text):
    result = {}
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        document = json.loads(line)
        if "batchWatermarkMs" in document or "batchTimestampMs" in document:
            continue
        for topic, partitions in document.items():
            result.setdefault(topic, {}).update({str(p): int(o) for p, o in partitions.items()})
    return result


def parse_manifest_frontier(text):
    result = {}
    for item in json.loads(text)["cutoff"]:
        partitions = result.setdefault(item["topic"], {})
        partition = str(item["partition"])
        partitions[partition] = max(partitions.get(partition, 0), int(item["end_offset"]) + 1)
    return result


def escape(value):
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def sample(name, value, **labels):
    pairs = ",".join(f'{key}="{escape(val)}"' for key, val in sorted(labels.items()))
    return f"{name}{{{pairs}}} {value}" if pairs else f"{name} {value}"


def _utc_seconds(value):
    if not isinstance(value, datetime):
        return None
    aware = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
    return int(aware.timestamp())


def webhdfs(path, operation, **params):
    query = urllib.parse.urlencode({"op": operation, **params})
    url = f"{WEBHDFS}/webhdfs/v1{urllib.parse.quote(path)}?{query}"
    with urllib.request.urlopen(url, timeout=10) as response:  # follows the DataNode redirect
        return response.read().decode("utf-8")


def _jmx_bean(name):
    url = f"{WEBHDFS}/jmx?{urllib.parse.urlencode({'qry': f'Hadoop:service=NameNode,name={name}'})}"
    with urllib.request.urlopen(url, timeout=10) as response:
        beans = json.loads(response.read().decode("utf-8")).get("beans", [])
    return beans[0] if beans else {}


def newest(directory, pattern):
    listing = json.loads(webhdfs(directory, "LISTSTATUS"))["FileStatuses"]["FileStatus"]
    names = sorted((item["pathSuffix"] for item in listing if re.fullmatch(pattern, item["pathSuffix"])),
                   key=lambda name: int(re.match(r"\d+", name)[0]))
    return names[-1] if names else None


def archive_positions():
    name = newest(ARCHIVE_MANIFESTS, r"[0-9]{12}\.json")
    return parse_manifest_frontier(webhdfs(f"{ARCHIVE_MANIFESTS}/{name}", "OPEN")) if name else {}


def speed_positions():
    name = newest(f"{SPEED_CHECKPOINT}/commits", r"[0-9]+")  # a batch counts once it is committed
    return parse_checkpoint_offsets(webhdfs(f"{SPEED_CHECKPOINT}/offsets/{name}", "OPEN")) if name else {}


def hdfs_lines():
    state = _jmx_bean("FSNamesystemState")
    fs = _jmx_bean("FSNamesystem")
    if not state and not fs:
        raise ValueError("empty HDFS JMX response")
    lines = []
    for key, metric in (
        ("CapacityTotal", "urban_air_hdfs_capacity_total_bytes"),
        ("CapacityUsed", "urban_air_hdfs_capacity_used_bytes"),
        ("CapacityRemaining", "urban_air_hdfs_capacity_remaining_bytes"),
        ("BlocksTotal", "urban_air_hdfs_blocks_total"),
        ("UnderReplicatedBlocks", "urban_air_hdfs_under_replicated_blocks"),
        ("FilesTotal", "urban_air_hdfs_files_total"),
    ):
        val = state.get(key) if state.get(key) is not None else fs.get(key)
        if val is not None:
            lines.append(sample(metric, int(val)))
    missing = fs.get("MissingBlocks")
    lines.append(sample("urban_air_hdfs_missing_blocks", int(missing) if missing is not None else 0))
    live_dn = state.get("NumLiveDataNodes")
    dead_dn = state.get("NumDeadDataNodes")
    if live_dn is not None:
        lines.append(sample("urban_air_hdfs_datanodes", int(live_dn), state="live"))
    if dead_dn is not None:
        lines.append(sample("urban_air_hdfs_datanodes", int(dead_dn), state="dead"))
    fs_state = state.get("FSState") or fs.get("FSState")
    if fs_state is not None:
        lines.append(sample("urban_air_hdfs_safe_mode", 0 if fs_state == "Operational" else 1))
    return lines


def station_coordinates(station):
    point = station.get("geo")
    if not isinstance(point, dict) or point.get("type") != "Point":
        return None
    coordinates = point.get("coordinates")
    if not isinstance(coordinates, (list, tuple)) or len(coordinates) < 2:
        return None
    longitude, latitude = coordinates[:2]
    if any(isinstance(value, bool) or not isinstance(value, (int, float))
           for value in (latitude, longitude)):
        return None
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return None
    return latitude, longitude


def station_map_lines(database):
    """Join the newest observed PM2.5 period per station to the live catalog."""
    latest = list(database["latest_measurements"].aggregate(
        [
            {"$match": {
                "parameter": "pm25",
                "station_id": {"$type": "string", "$ne": ""},
                "period_end": {"$type": "date", "$lte": datetime.now(timezone.utc)},
            }},
            {"$group": {"_id": "$station_id", "period_end": {"$max": "$period_end"}}},
            {"$sort": {"period_end": -1, "_id": 1}},
            {"$limit": STATION_MAP_CANDIDATES},
        ],
        maxTimeMS=STATION_MAP_QUERY_MS,
    ))
    if not latest:
        return []
    catalog = {
        station["_id"]: station
        for station in database["stations"].find(
            {"_id": {"$in": [row["_id"] for row in latest]}},
            {"geo": 1, "name": 1},
            max_time_ms=STATION_MAP_QUERY_MS,
        )
    }

    lines = []
    for row in latest:
        station_id = row["_id"]
        station = catalog.get(station_id, {})
        coordinates = station_coordinates(station)
        period_end = _utc_seconds(row.get("period_end"))
        if coordinates is None or period_end is None:
            continue
        latitude, longitude = coordinates
        lines.append(sample(
            "urban_air_station_pm25_latest_timestamp_seconds",
            period_end,
            station_id=station_id,
            station=station.get("name") or station_id,
            latitude=latitude,
            longitude=longitude,
        ))
        if len(lines) == STATION_MAP_LIMIT:
            break
    return lines


def mongo_lines():
    from pymongo import MongoClient
    from pymongo.errors import PyMongoError

    client = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000)
    try:
        lines = []
        collections_by_db = {}
        for database_name in DATABASES:
            database = client[database_name]
            names = sorted(database.list_collection_names())
            collections_by_db[database_name] = set(names)
            for collection in names:
                count = database[collection].estimated_document_count()
                lines.append(sample("urban_air_mongo_documents", count, database=database_name, collection=collection))
            try:
                stats = database.command("dbStats", maxTimeMS=10000)
                for field, metric in (
                    ("dataSize", "urban_air_mongo_data_bytes"),
                    ("storageSize", "urban_air_mongo_storage_bytes"),
                    ("indexSize", "urban_air_mongo_index_bytes"),
                ):
                    if stats.get(field) is not None:
                        lines.append(sample(metric, int(stats[field]), database=database_name))
            except Exception:  # noqa: BLE001
                pass

        live_name = DATABASES[0]
        live = client[live_name]
        live_cols = collections_by_db.get(live_name, set())
        if "key_dependencies" in live_cols:
            dirty = live["key_dependencies"].count_documents({"dirty": True}, maxTimeMS=15000)
            lines.append(sample("urban_air_dirty_keys", dirty))
        if "speed_batches" in live_cols:
            latest = live["speed_batches"].find_one(sort=[("_id", -1)])
            stamp = getattr(latest.get("_id") if latest else None, "generation_time", None)
            if stamp:
                lines.append(sample("urban_air_speed_batches_latest_timestamp_seconds", int(stamp.timestamp())))
        for col, metric in (
            ("cities", "urban_air_cities_total"),
            ("stations", "urban_air_stations_total"),
            ("stream_rejections", "urban_air_stream_rejections_total"),
            ("models", "urban_air_models_total"),
            ("predictions", "urban_air_predictions_total"),
        ):
            if col in live_cols:
                lines.append(sample(metric, live[col].estimated_document_count()))
        if "latest_measurements" in live_cols:
            latest_col = live["latest_measurements"]
            lines.append(sample(
                "urban_air_stations_with_latest",
                len(latest_col.distinct("station_id", maxTimeMS=10000)),
            ))
            for row in latest_col.aggregate(
                [{"$group": {"_id": "$parameter", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}, {"$limit": 20}],
                maxTimeMS=10000,
            ):
                param = row.get("_id")
                if param:
                    lines.append(sample("urban_air_latest_measurements_by_parameter", int(row["n"]), parameter=param))
            newest_event = latest_col.find_one(sort=[("period_end", -1)], projection={"period_end": 1}, max_time_ms=10000)
            ts_event = _utc_seconds(newest_event.get("period_end") if newest_event else None)
            if ts_event is not None:
                lines.append(sample("urban_air_latest_event_timestamp_seconds", ts_event))
            newest_coll = latest_col.find_one(sort=[("collected_at", -1)], projection={"collected_at": 1}, max_time_ms=10000)
            ts_coll = _utc_seconds(newest_coll.get("collected_at") if newest_coll else None)
            if ts_coll is not None:
                lines.append(sample("urban_air_latest_collected_timestamp_seconds", ts_coll))
            if "stations" in live_cols:
                try:
                    lines.extend(station_map_lines(live))
                except PyMongoError:
                    lines.append(sample("urban_air_exporter_source_up", 0, source="station_map"))
                else:
                    lines.append(sample("urban_air_exporter_source_up", 1, source="station_map"))

        coll_name = DATABASES[1]
        collector_db = client[coll_name]
        coll_cols = collections_by_db.get(coll_name, set())
        if "collector_outbox" in coll_cols:
            lines.append(sample("urban_air_collector_outbox_pending", collector_db["collector_outbox"].estimated_document_count()))
        if "collector_jobs" in coll_cols:
            for row in collector_db["collector_jobs"].aggregate(
                [{"$group": {"_id": {"kind": "$kind", "err": {"$ne": ["$last_error", None]}}, "n": {"$sum": 1}}}],
                maxTimeMS=10000,
            ):
                ident = row.get("_id") or {}
                kind = ident.get("kind") or "unknown"
                state = "error" if ident.get("err") else "ok"
                lines.append(sample("urban_air_collector_jobs", int(row["n"]), kind=kind, state=state))
        if "api_budgets" in coll_cols:
            now_ts = time.time()
            for doc in collector_db["api_budgets"].find({}, {"blocked_until": 1, "requests": 1}, max_time_ms=10000):
                provider = str(doc.get("_id", "unknown")).split(":")[0]
                lines.append(sample("urban_air_api_budget_requests", len(doc.get("requests") or []), provider=provider))
                blocked_ts = _utc_seconds(doc.get("blocked_until")) or 0
                lines.append(sample("urban_air_api_budget_blocked_seconds", max(0, int(blocked_ts - now_ts)), provider=provider))
        return lines
    finally:
        client.close()


def collect():
    lines = []
    for source, function, metric in (
        ("archive", archive_positions, "urban_air_archive_next_offset"),
        ("speed", speed_positions, "urban_air_speed_next_offset"),
    ):
        try:
            for topic, partitions in function().items():
                lines += [sample(metric, offset, topic=topic, partition=partition) for partition, offset in sorted(partitions.items())]
            lines.append(sample("urban_air_exporter_source_up", 1, source=source))
        except (urllib.error.URLError, OSError, ValueError, KeyError):
            lines.append(sample("urban_air_exporter_source_up", 0, source=source))
    try:
        lines += hdfs_lines()
        lines.append(sample("urban_air_exporter_source_up", 1, source="hdfs"))
    except (urllib.error.URLError, OSError, ValueError, KeyError):
        lines.append(sample("urban_air_exporter_source_up", 0, source="hdfs"))
    try:
        lines += mongo_lines()
        lines.append(sample("urban_air_exporter_source_up", 1, source="mongo"))
    except Exception:  # noqa: BLE001 - any driver error just marks the source down
        lines.append(sample("urban_air_exporter_source_up", 0, source="mongo"))
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    lock = threading.Lock()
    cached = ("", 0.0)

    def do_GET(self):  # noqa: N802 - http.server API
        if self.path == "/healthz":
            body = b"ok\n"
        elif self.path == "/metrics":
            with Handler.lock:
                text, taken = Handler.cached
                if time.monotonic() - taken > CACHE_SECONDS:
                    text, taken = collect(), time.monotonic()
                    Handler.cached = (text, taken)
            body = text.encode("utf-8")
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):  # keep the pod log quiet
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", int(os.getenv("PORT", "9216"))), Handler).serve_forever()
