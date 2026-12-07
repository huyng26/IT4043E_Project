#!/usr/bin/env bash
# Wait for a writable HDFS with both DataNodes, then create the project directory.
set -euo pipefail

for attempt in $(seq 60); do
  nodes="$(hdfs dfsadmin -report -live 2> /dev/null | grep -c '^Name:' || true)"
  [[ "${nodes}" -ge 2 ]] && break
  [[ "${attempt}" == 60 ]] && { echo "expected 2 live DataNodes, found ${nodes}" >&2; exit 1; }
  sleep 5
done
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /urban-air
hdfs dfs -chown streaming /urban-air
