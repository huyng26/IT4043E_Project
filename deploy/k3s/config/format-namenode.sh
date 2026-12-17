#!/usr/bin/env bash
# Format the NameNode exactly once, and only when an operator asked for it.
# An empty directory alone is not proof of a first install: it is also what an
# unmounted data disk looks like, and formatting would abandon the real metadata.
set -euo pipefail
dir="${NAME_DIR:-/data/name}"

if [[ -f "${dir}/current/VERSION" ]]; then
  echo "NameNode already formatted; leaving ${dir} untouched"
  exit 0
fi
if [[ -d "${dir}" && -n "$(ls -A "${dir}")" ]]; then
  echo "refusing: ${dir} has content but no current/VERSION; inspect it by hand" >&2
  exit 1
fi
if [[ "${HDFS_ALLOW_FORMAT:-}" != "true" ]]; then
  echo "refusing: ${dir} is empty. If this is the first install (not a missing disk)," >&2
  echo "create ConfigMap hdfs-bootstrap with HDFS_ALLOW_FORMAT=true; see docs/deployment.md (Operations)" >&2
  exit 1
fi
exec hdfs namenode -format -nonInteractive
