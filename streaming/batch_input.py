"""The frozen input of one batch generation: cutoff document and optional context.

Pure validation; no Spark or MongoDB. The cutoff document is written by the raw
archive (``docs/batch-serving.md``). The batch reads only that document and the
files it lists, and treats any disagreement between them as a failed build.
"""

import json
import re
from collections.abc import Mapping
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from models import digest, utc_time
from streaming.products import (
    DATASETS,
    LIVE_RUN_ID,
    PRODUCT_SCHEMA_VERSION,
    RULE_VERSIONS,
)
from streaming.quality.coverage import parse_catalog

CUTOFF_SCHEMA_VERSION = 1
MAX_WINDOW_HOURS = 24 * 366
_SHA256 = re.compile(r"[0-9a-f]{64}")
_PATH = re.compile(r"[A-Za-z0-9._=/-]+")  # no URI schemes and no Spark glob characters
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


class InputError(ValueError):
    """The frozen input is malformed or does not match its archive files."""


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise InputError(message)


def _text(value: object, what: str) -> str:
    _require(isinstance(value, str) and bool(value.strip()), f"{what} must be a nonempty string")
    return str(value)


def _count(value: object, what: str) -> int:
    _require(type(value) is int and value >= 0, f"{what} must be a nonnegative integer")  # type: ignore[operator]
    return value  # type: ignore[return-value]


def _sha(value: object, what: str) -> str:
    _require(isinstance(value, str) and _SHA256.fullmatch(value) is not None,
             f"{what} must be a SHA-256 digest")
    return str(value)


def check_name(value: object, what: str) -> str:
    """A path-safe name: generation and run IDs become directory names."""
    _require(isinstance(value, str) and _NAME.fullmatch(value) is not None,
             f"{what} must use only letters, digits, '.', '_' and '-'")
    return str(value)


def validate_cutoff(document: object) -> dict[str, Any]:
    """Check an archive cutoff document (v1) and return it."""
    _require(isinstance(document, dict), "cutoff document must be an object")
    assert isinstance(document, dict)
    missing = {"schema_version", "dataset", "run_id", "manifest_id", "manifest_sha256",
               "cutoff", "files"} - document.keys()
    _require(not missing, "missing cutoff fields: " + ", ".join(sorted(missing)))
    _require(document["schema_version"] == CUTOFF_SCHEMA_VERSION
             and type(document["schema_version"]) is int,
             f"cutoff schema_version must be {CUTOFF_SCHEMA_VERSION}")
    dataset = document["dataset"]
    _require(dataset in DATASETS, f"dataset must be one of {DATASETS}")
    run_id = check_name(document["run_id"], "run_id")
    _require((dataset == "live") == (run_id == LIVE_RUN_ID),
             "run_id 'live' belongs to the live dataset and only to it")
    _text(document["manifest_id"], "manifest_id")
    _sha(document["manifest_sha256"], "manifest_sha256")
    for field in ("cutoff", "files"):
        _require(isinstance(document[field], list) and bool(document[field]),
                 f"{field} must be a nonempty list")
    seen = set()
    for entry in document["cutoff"]:
        _require(isinstance(entry, dict), "cutoff entries must be objects")
        key = (_text(entry.get("topic"), "topic"), _text(entry.get("topic_epoch"), "topic_epoch"),
               _count(entry.get("partition"), "partition"))
        start = _count(entry.get("start_offset"), "start_offset")
        _require(start <= _count(entry.get("end_offset"), "end_offset"),
                 "end_offset is inclusive and cannot precede start_offset")
        _require(key not in seen, f"duplicate cutoff entry: {key}")
        seen.add(key)
    topics = {key[0] for key in seen}
    paths = set()
    for entry in document["files"]:
        _require(isinstance(entry, dict), "files entries must be objects")
        path = _text(entry.get("path"), "path")
        topic = _text(entry.get("topic"), "file topic")
        parts = path.split("/")
        _require(_PATH.fullmatch(path) is not None and not {"", ".", ".."} & set(parts),
                 f"file path must be relative to the archive root: {path}")
        _require(parts[:4] == ["raw", dataset, run_id, topic],
                 f"file path is outside this dataset/run/topic: {path}")
        _require(topic in topics, f"file topic has no cutoff entry: {topic}")
        _require(path not in paths, f"file listed twice: {path}")
        paths.add(path)
        _sha(entry.get("sha256"), "file sha256")
        _count(entry.get("record_count"), "record_count")
    return document


def load_cutoff(path: str | Path) -> dict[str, Any]:
    return validate_cutoff(json.loads(Path(path).read_text(encoding="utf-8")))


class BatchContext:
    """Optional frozen context: expected sensors, station-weather map and window.

    Nothing here is inferred from the data. Without a catalog (or a window, for the
    summary) coverage is null with a reason.
    """

    def __init__(
        self,
        *,
        catalog: object = None,
        mappings: object = None,
        window_start: datetime | None = None,
        window_end: datetime | None = None,
    ):
        self.catalog = None if catalog is None else parse_catalog(catalog)
        self.catalog_version = None if catalog is None else digest(catalog)[:16]
        self.mappings: list[dict[str, str]] = []
        self.mapping_version = None if mappings is None else digest(mappings)[:16]
        if mappings is not None:
            _require(isinstance(mappings, dict) and mappings.get("schema_version") == 1
                     and isinstance(mappings.get("mappings"), list),
                     "mapping file must be a station-weather document (schema_version 1)")
            assert isinstance(mappings, dict)
            stations = set()
            for row in mappings["mappings"]:
                _require(isinstance(row, dict)
                         and set(row) == {"station_id", "location_id", "model"},
                         "a mapping needs exactly station_id, location_id and model")
                for field in row:
                    _text(row[field], field)
                key = row["station_id"], row["model"]
                _require(key not in stations, f"station/model is mapped twice: {key}")
                stations.add(key)
                self.mappings.append(dict(row))
        _require((window_start is None) == (window_end is None),
                 "window start and end must be given together")
        self.window: tuple[datetime, datetime] | None = None
        if window_start is not None and window_end is not None:
            for value in (window_start, window_end):
                _require(value.utcoffset() is not None
                         and not (value.minute or value.second or value.microsecond),
                         "window bounds must be aware whole hours")
            _require(timedelta(0) < window_end - window_start
                     <= timedelta(hours=MAX_WINDOW_HOURS),
                     f"window must be increasing and at most {MAX_WINDOW_HOURS} hours")
            self.window = window_start, window_end

    @classmethod
    def load(
        cls, *, catalog_file: str | None = None, mapping_file: str | None = None,
        window_start: str | None = None, window_end: str | None = None,
    ) -> "BatchContext":
        def read(path):
            return None if path is None else json.loads(Path(path).read_text(encoding="utf-8"))

        def time(value, field):
            return None if value is None else utc_time(value, field)

        return cls(
            catalog=read(catalog_file), mappings=read(mapping_file),
            window_start=time(window_start, "window_start"),
            window_end=time(window_end, "window_end"),
        )


def input_manifest(
    cutoff: Mapping[str, Any], context: BatchContext, *, rule_version: str
) -> dict[str, Any]:
    """Everything that determines a generation's rows, plus its hash.

    Two builds with equal ``input_sha256`` must produce equal rows, which is what
    makes a retry of the same generation safe.
    """
    _require(rule_version in RULE_VERSIONS, f"rule version must be one of {RULE_VERSIONS}")
    manifest: dict[str, Any] = {
        "product_schema_version": PRODUCT_SCHEMA_VERSION,
        "scope": cutoff["dataset"],
        "run_id": cutoff["run_id"],
        "rule_version": rule_version,
        "manifest_id": cutoff["manifest_id"],
        "manifest_sha256": cutoff["manifest_sha256"],
        "cutoff": sorted(
            ({f: c[f] for f in ("topic", "topic_epoch", "partition", "start_offset", "end_offset")}
             for c in cutoff["cutoff"]),
            key=lambda c: (c["topic"], c["topic_epoch"], c["partition"]),
        ),
        "files": sorted(
            ({f: e[f] for f in ("path", "sha256", "record_count", "topic")}
             for e in cutoff["files"]),
            key=lambda e: e["path"],
        ),
        "catalog_version": context.catalog_version,
        "mapping_version": context.mapping_version,
        "window": None if context.window is None
        else [value.isoformat() for value in context.window],
    }
    return {**manifest, "input_sha256": digest(manifest)}
