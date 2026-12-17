"""Helpers shared by the P7 jobs: times, JSON files on any Hadoop file system, versions."""

import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

HOUR = 3600
# Fixed-width UTC text used by every product time (see streaming.products.order_text).
TEXT_TIME = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'+00:00'"
PY_TEXT_TIME = "%Y-%m-%dT%H:%M:%S.%f+00:00"


def epoch_of(value: str | datetime) -> int:
    """Epoch seconds of a timezone-aware ISO time; refuses naive times."""
    moment = datetime.fromisoformat(value) if isinstance(value, str) else value
    if moment.tzinfo is None:
        raise ValueError("a timezone is required")
    return int(moment.astimezone(UTC).timestamp())


def text_of(epoch: int) -> str:
    """The fixed-width product text of an epoch."""
    return datetime.fromtimestamp(epoch, UTC).strftime(PY_TEXT_TIME)


def whole_hour(epoch: int, what: str = "time") -> int:
    if epoch % HOUR:
        raise ValueError(f"{what} must be a whole UTC hour")
    return epoch


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def canonical(document: Any) -> str:
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def code_version() -> dict[str, str | None]:
    """Identify the code: a content hash of ``ml/*.py`` and, when the image sets it, the commit."""
    digest = hashlib.sha256()
    for path in sorted(Path(__file__).parent.glob("*.py")):
        digest.update(path.name.encode())
        digest.update(path.read_bytes())
    return {"ml_sha256": digest.hexdigest(), "git_commit": os.getenv("GIT_COMMIT") or None}


def spark_session(name: str, master: str | None = None) -> Any:
    """The same minimal session as the batch job; cluster defaults decide the rest."""
    from streaming.quality_batch import spark_session as session

    return session(name, master)


# --- Files through the Hadoop API, so local paths and hdfs:// behave alike ------


def _target(spark: Any, path: str) -> tuple[Any, Any]:
    target = spark._jvm.org.apache.hadoop.fs.Path(path)
    return target, target.getFileSystem(spark._jsc.hadoopConfiguration())


def write_text(spark: Any, path: str, text: str) -> None:
    """Write one file (overwriting) and create its parent directories."""
    target, fs = _target(spark, path)
    stream = fs.create(target, True)
    try:
        stream.write(bytearray(text.encode("utf-8")))
    finally:
        stream.close()


def read_text(spark: Any, path: str) -> str:
    return spark.sparkContext.wholeTextFiles(path).first()[1]


def exists(spark: Any, path: str) -> bool:
    target, fs = _target(spark, path)
    return bool(fs.exists(target))


def write_json(spark: Any, path: str, document: Any) -> None:
    write_text(spark, path, json.dumps(document, indent=1, sort_keys=True, ensure_ascii=False) + "\n")


def read_json(spark: Any, path: str) -> Any:
    return json.loads(read_text(spark, path))


def load_context(spark: Any, *, mapping_file: str | None = None,
                 catalog_file: str | None = None) -> Any:
    """Load frozen station-weather mapping and catalog from local paths or ``hdfs://``."""
    from streaming.batch_input import BatchContext

    def read(path: str | None) -> Any:
        if not path:
            return None
        if "://" in path:
            return read_json(spark, path)
        return json.loads(Path(path).read_text(encoding="utf-8"))

    return BatchContext(catalog=read(catalog_file), mappings=read(mapping_file))
