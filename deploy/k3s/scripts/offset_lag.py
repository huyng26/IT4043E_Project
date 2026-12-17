#!/usr/bin/env python3
"""Offset and lag arithmetic for collect-evidence.sh and check-health.sh (standard library only).

Spark Structured Streaming and the raw archiver do not commit offsets to Kafka consumer
groups, so ``kafka-consumer-groups.sh`` shows nothing useful for them. Their real position is
in HDFS: the speed query's checkpoint (``offsets/<batch>``: next offset to read) and the
archiver's newest manifest (``cutoff``: last committed offset, inclusive). Lag is the Kafka
log end minus that position, per topic.

    offset_lag.py kafka-end FILE            parse `kafka-get-offsets.sh` output -> JSON
    offset_lag.py checkpoint FILE           parse a Spark `offsets/<n>` file -> JSON
    offset_lag.py manifest FILE             parse an archive manifest's cutoff -> JSON
    offset_lag.py lag END.json POS.json     lag per topic from two of the above
"""

import json
import sys


def parse_kafka_end(text):
    """``topic:partition:offset`` lines -> {topic: {partition: log_end_offset}}."""
    result = {}
    for line in text.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
            result.setdefault(parts[0], {})[parts[1]] = int(parts[2])
    return result


def parse_checkpoint_offsets(text):
    """A Spark ``offsets/<batch>`` file -> {topic: {partition: next_offset_to_read}}.

    The file is ``v1``, a metadata object, then one JSON object per source.
    """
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
    """An archive manifest -> {topic: {partition: next_offset_to_archive}} (end + 1)."""
    result = {}
    for item in json.loads(text)["cutoff"]:
        partitions = result.setdefault(item["topic"], {})
        partition = str(item["partition"])
        partitions[partition] = max(partitions.get(partition, 0), int(item["end_offset"]) + 1)
    return result


def lag(log_end, position):
    """Records between the Kafka log end and ``position`` (next offset to process).

    A partition missing from ``position`` counts fully as lag from offset 0 only when
    ``position`` mentions the topic at all; topics a consumer never read are reported with
    ``"unread": true`` instead of an invented number.
    """
    topics = {}
    total = 0
    for topic, partitions in sorted(log_end.items()):
        if topic not in position:
            topics[topic] = {"unread": True, "partitions": {}, "lag": None}
            continue
        per_partition = {
            partition: max(0, end - position[topic].get(partition, 0))
            for partition, end in sorted(partitions.items())
        }
        topics[topic] = {"unread": False, "partitions": per_partition, "lag": sum(per_partition.values())}
        total += topics[topic]["lag"]
    return {"total_lag": total, "topics": topics}


def main(argv):
    command, *paths = argv
    texts = [open(path, encoding="utf-8").read() for path in paths]
    if command == "kafka-end":
        print(json.dumps(parse_kafka_end(texts[0])))
    elif command == "checkpoint":
        print(json.dumps(parse_checkpoint_offsets(texts[0])))
    elif command == "manifest":
        print(json.dumps(parse_manifest_frontier(texts[0])))
    elif command == "lag":
        print(json.dumps(lag(json.loads(texts[0]), json.loads(texts[1])), indent=2))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
