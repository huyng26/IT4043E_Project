#!/usr/bin/env bash
# Create missing topics. --if-not-exists never alters an existing one.
#
# Seven days covers a weekend of downtime plus archive catch-up. The size cap of
# 1 GiB per partition bounds all 21 partitions to about 24 GiB including active
# segments, inside the 25-GiB Kafka budget. If either limit ever overtakes the
# archiver, it stops with a gap error instead of skipping records.
set -euo pipefail
tool="${KAFKA_TOPICS_TOOL:-/opt/kafka/bin/kafka-topics.sh}"
server="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"

for attempt in $(seq 60); do
  "${tool}" --bootstrap-server "${server}" --list > /dev/null 2>&1 && break
  [[ "${attempt}" == 60 ]] && { echo "Kafka at ${server} is not reachable" >&2; exit 1; }
  sleep 5
done

live="air_quality_raw weather_raw air_quality_latest source_catalog"
experiment="quality_replay_raw quality_replay_normal quality_replay_noisy"
for topic in ${live} ${experiment}; do
  "${tool}" --bootstrap-server "${server}" --create --if-not-exists --topic "${topic}" \
    --partitions 3 --replication-factor 1 \
    --config retention.ms=604800000 \
    --config retention.bytes=1073741824 \
    --config segment.bytes=134217728
done
