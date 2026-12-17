#!/usr/bin/env bash
# Shared read-only helpers for collect-evidence.sh and check-health.sh. Source it.
# Everything goes through `kubectl exec` into the running pods; no secret is printed.
# shellcheck disable=SC2034  # names defined here are used by the scripts that source this file

NS="${NAMESPACE:-urban-air}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

k() { kubectl -n "${NS}" "$@"; }

# Log end offsets of every topic: lines "topic:partition:offset".
kafka_end_offsets() {
  k exec kafka-0 -- /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --time -1
}

# Newest archive manifest of a dataset as JSON (live/live by default).
archive_latest_manifest() {
  local dataset="${1:-live}" run="${2:-live}" dir latest
  dir="/urban-air/archive-manifests/${dataset}/${run}"
  latest="$(k exec hdfs-namenode-0 -- hdfs dfs -ls "${dir}" 2> /dev/null | awk '{print $NF}' | grep -E '/[0-9]{12}\.json$' | sort | tail -1)"
  [[ -n "${latest}" ]] || return 1
  k exec hdfs-namenode-0 -- hdfs dfs -cat "${latest}"
}

# HDFS checkpoint directory of the speed job, from its own Deployment so it follows the manifest.
speed_checkpoint_path() {
  k get deployment spark-speed \
    -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="STREAMING_CHECKPOINT_LOCATION")].value}' 2> /dev/null |
    sed -E 's|^hdfs://[^/]+||'
}

# Offsets file of the newest COMPLETED micro-batch (commits/<n> exists) of a checkpoint.
speed_latest_offsets() {
  local checkpoint="$1" last
  last="$(k exec hdfs-namenode-0 -- hdfs dfs -ls "${checkpoint}/commits" 2> /dev/null | awk '{print $NF}' | grep -E '/[0-9]+$' | sed -E 's|.*/||' | sort -n | tail -1)"
  [[ -n "${last}" ]] || return 1
  k exec hdfs-namenode-0 -- hdfs dfs -cat "${checkpoint}/offsets/${last}"
}

# JSON document with collection counts, dirty keys and the newest speed_batches document.
mongo_summary() {
  # shellcheck disable=SC2016  # the single-quoted program is meant for the shell inside the pod
  k exec mongodb-0 -- sh -c 'mongosh --quiet -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --eval "
const out = {databases: {}};
for (const name of [\"urban_air_quality\", \"urban_air_quality_collector\", \"urban_air_quality_quality\"]) {
  const d = db.getSiblingDB(name); const counts = {};
  for (const c of d.getCollectionNames().sort()) counts[c] = d.getCollection(c).estimatedDocumentCount();
  out.databases[name] = counts;
}
const live = db.getSiblingDB(\"urban_air_quality\");
out.dirty_keys = live.key_dependencies.countDocuments({dirty: true}, {maxTimeMS: 20000});
const names = live.getCollectionNames();
out.speed_batches_present = names.includes(\"speed_batches\");
if (out.speed_batches_present) {
  const last = live.speed_batches.find().sort({_id: -1}).limit(1).toArray();
  out.speed_batches_latest = last.length ? last[0] : null;
  out.speed_batches_latest_id_time = last.length && last[0]._id.getTimestamp ? last[0]._id.getTimestamp() : null;
}
print(EJSON.stringify(out, {relaxed: true}));
"'
}

# Used percentage of the data disk as seen from a pod that mounts a volume on it.
data_disk_percent() {  # pod, mount path
  k exec "$1" -- df -P "$2" 2> /dev/null | awk 'NR == 2 {gsub("%", "", $5); print $5}'
}
