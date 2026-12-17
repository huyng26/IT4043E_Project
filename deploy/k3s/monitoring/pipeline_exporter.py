#!/usr/bin/env python3
"""Prometheus exporter for what only this pipeline knows (standard library + pymongo).

    urban_air_archive_next_offset{topic,partition}   next offset the raw archiver needs
    urban_air_speed_next_offset{topic,partition}     next offset the speed query reads
    urban_air_mongo_documents{database,collection}   estimated documents per collection
    urban_air_dirty_keys                             product keys waiting for recomputation
    urban_air_speed_batches_latest_timestamp_seconds creation time of the newest speed_batches document
    urban_air_exporter_source_up{source}             1 when that source answered

Grafana subtracts these from kafka-exporter's ``kafka_topic_partition_current_offset`` to draw
lag. Spark Structured Streaming and the archiver do not commit offsets to Kafka consumer
groups, so their positions come from HDFS: the speed query's checkpoint (``offsets/<n>`` of the
newest completed batch) and the archiver's newest manifest, both through WebHDFS. Read-only:
it uses the mongo-reader credentials and only issues GET requests.

The two parsing functions mirror deploy/k3s/scripts/offset_lag.py (a ConfigMap cannot include
files from outside its kustomization); tests/test_deploy.py checks that they agree.
"""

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


def webhdfs(path, operation, **params):
    query = urllib.parse.urlencode({"op": operation, **params})
    url = f"{WEBHDFS}/webhdfs/v1{urllib.parse.quote(path)}?{query}"
    with urllib.request.urlopen(url, timeout=10) as response:  # follows the DataNode redirect
        return response.read().decode("utf-8")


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


def mongo_lines():
    from pymongo import MongoClient

    client = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000)
    try:
        lines = []
        for database_name in DATABASES:
            database = client[database_name]
            for collection in sorted(database.list_collection_names()):
                count = database[collection].estimated_document_count()
                lines.append(sample("urban_air_mongo_documents", count, database=database_name, collection=collection))
        live = client[DATABASES[0]]
        dirty = live["key_dependencies"].count_documents({"dirty": True}, maxTimeMS=15000)
        lines.append(sample("urban_air_dirty_keys", dirty))
        if "speed_batches" in live.list_collection_names():
            latest = live["speed_batches"].find_one(sort=[("_id", -1)])
            stamp = getattr(latest.get("_id") if latest else None, "generation_time", None)
            if stamp:
                lines.append(sample("urban_air_speed_batches_latest_timestamp_seconds", int(stamp.timestamp())))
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
