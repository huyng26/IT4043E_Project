#!/usr/bin/env bash
# Wait for a writable HDFS with both DataNodes, then create the project directories.
# Idempotent: `-mkdir -p` and `-chown` are safe on every start. Layout (docs/deployment.md):
#   raw/ archive-manifests/ batch/ checkpoints/   created by the archiver, batch and speed jobs
#   spark-events/   event logs read by the Spark History Server
#   features/ models/ context/   forecasting (features/<feature_version>/, models/<model_id>/, context/)
#   bench/ graph/ diagnostics/   benchmarks, station graph, streaming demo diagnostics
# Spark's event logger refuses to start when its directory is missing, so this Job must finish
# before the first Spark pod can stay up (kubectl wait ... job/init-hdfs).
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
for dir in spark-events features models context bench graph diagnostics checkpoints checkpoints/speed checkpoints/diagnostics; do
  hdfs dfs -mkdir -p "/urban-air/${dir}"
  hdfs dfs -chown streaming "/urban-air/${dir}"
done
hdfs dfs -ls /urban-air
