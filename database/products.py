"""Derived product storage: immutable batch generations and the active pointer.

Functions take a pymongo-style ``Database``. The product schema is versioned on its
own; the serving (v2) and quality (v1) schemas are unchanged.

``batch_generations``   one document per build: building -> validated | failed
``batch_hourly_views``  PM2.5 station-hour rows of one generation
``batch_weather_views`` weather rows (all vintages of a key) of one generation
``quality_summaries``   hourly per-domain counts of one generation
``active_generations``  one compare-and-swap pointer per scope/run/rule
``promoted_rules``      which rule version a scope/run serves
``key_dependencies``, ``speed_frontiers``  see ``database.serving``

Rows are insert-only. Their content depends only on the generation's frozen input,
so a retry rewrites nothing, and a row that differs from what is stored is an error
rather than an update.
"""

import os
import uuid
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any

from pymongo import ReturnDocument, UpdateOne
from pymongo.errors import CollectionInvalid, DuplicateKeyError

from database.quality_schema import (
    LIVE_MARKER_COLLECTIONS,
    QUALITY_COLLECTIONS,
    check_experiment_database,
)
from models import digest
from streaming.products import PRODUCT_SCHEMA_VERSION

HOURLY, WEATHER, SUMMARIES = "batch_hourly_views", "batch_weather_views", "quality_summaries"
GENERATION_ROWS = (HOURLY, WEATHER, SUMMARIES)
DEFAULT_EXPERIMENT_DATABASE = "urban_air_quality_quality"
WRITE_CHUNK = 500


class GenerationError(RuntimeError):
    """A generation transition was refused; the active pointer did not change."""


class PublicationLost(GenerationError):
    """Another generation became active since this build started."""


_STRING = {"bsonType": "string"}
_DATE = {"bsonType": "date"}
_NUMBER = {"bsonType": ["double", "int", "long", "null"]}


def _validator(required: list[str], properties: Mapping[str, object]) -> dict[str, object]:
    return {
        "$jsonSchema": {
            "bsonType": "object",
            "required": ["_id", "schema_version", *required],
            "properties": {
                "_id": _STRING,
                "schema_version": {"enum": [PRODUCT_SCHEMA_VERSION]},
                **properties,
            },
        }
    }


VALIDATORS = {
    "batch_generations": _validator(
        ["scope", "run_id", "rule_version", "status", "manifest", "input_sha256", "owner"],
        {"scope": {"enum": ["live", "experiment"]},
         "status": {"enum": ["building", "validated", "failed"]}},
    ),
    HOURLY: _validator(
        ["generation_id", "key", "station_id", "hour_start", "value_ug_m3", "usable",
         "content_sha256"],
        {"hour_start": _DATE, "value_ug_m3": _NUMBER, "usable": {"bsonType": "bool"}},
    ),
    WEATHER: _validator(
        ["generation_id", "key", "location_id", "model", "valid_time", "vintages",
         "content_sha256"],
        {"valid_time": _DATE, "vintages": {"bsonType": "array"}},
    ),
    SUMMARIES: _validator(
        ["generation_id", "domain", "hour", "deliveries", "content_sha256"],
        {"domain": {"enum": ["pm25", "weather"]}, "hour": {"bsonType": ["date", "null"]}},
    ),
    "active_generations": _validator(
        ["scope", "run_id", "rule_version", "generation_id", "revision", "manifest"], {}
    ),
    "promoted_rules": _validator(["scope", "run_id", "rule_version"], {}),
    "key_dependencies": _validator(
        ["scope", "run_id", "key", "family", "entity_id", "time", "input_version", "pending"],
        {"time": _DATE, "pending": {"bsonType": "array"}},
    ),
    "speed_frontiers": _validator(["scope", "run_id"], {}),
}

INDEXES = {
    "batch_generations": [([("scope", 1), ("run_id", 1), ("created_at", -1)], {})],
    HOURLY: [([("generation_id", 1), ("station_id", 1), ("hour_start", 1)], {"unique": True})],
    WEATHER: [([("generation_id", 1), ("location_id", 1), ("valid_time", 1), ("model", 1)],
               {"unique": True})],
    SUMMARIES: [([("generation_id", 1), ("hour", 1), ("domain", 1)], {"unique": True})],
    "key_dependencies": [
        ([("scope", 1), ("run_id", 1), ("family", 1), ("entity_id", 1), ("time", 1), ("model", 1)],
         {"unique": True}),
        ([("scope", 1), ("run_id", 1), ("dirty", 1)], {}),
    ],
}


def now() -> datetime:
    return datetime.now(UTC)


# --- Isolation and initialization -------------------------------------------


def check_product_database(
    name: str, scope: str, environ: Mapping[str, str] | None = None
) -> str:
    """Refuse a database name that belongs to the other scope."""
    environ = os.environ if environ is None else environ
    if scope == "experiment":
        return check_experiment_database(name, environ)
    if scope != "live":
        raise ValueError("scope must be live or experiment")
    if not isinstance(name, str) or not name.strip():
        raise ValueError("an explicit database name is required")
    live = environ.get("MONGO_DATABASE", "urban_air_quality")
    if name in {
        environ.get("QUALITY_MONGO_DATABASE") or DEFAULT_EXPERIMENT_DATABASE,
        DEFAULT_EXPERIMENT_DATABASE,
        environ.get("MONGO_COLLECTOR_DATABASE", live + "_collector"),
        "urban_air_quality_collector",
    }:
        raise ValueError(f"{name!r} is not a live serving database")
    return name


def initialize_products(database: Any, scope: str) -> None:
    """Create the product collections; refuse a database of the other scope."""
    check_product_database(database.name, scope)
    foreign = set(database.list_collection_names()) & set(
        LIVE_MARKER_COLLECTIONS if scope == "experiment" else QUALITY_COLLECTIONS
    )
    recorded = database.control.find_one({"_id": "product_schema"}) or {}
    if foreign or recorded.get("scope", scope) != scope:
        raise ValueError(f"{database.name!r} holds data of another scope than {scope}")
    if recorded.get("version", 0) > PRODUCT_SCHEMA_VERSION:
        raise ValueError("the recorded product schema is newer than this code")
    for collection, rule in VALIDATORS.items():
        try:
            database.create_collection(collection, validator=rule, validationLevel="strict")
        except CollectionInvalid:
            database.command("collMod", collection, validator=rule, validationLevel="strict")
    for collection, definitions in INDEXES.items():
        for keys, options in definitions:
            database[collection].create_index(keys, **options)
    database.control.update_one(
        {"_id": "product_schema"},
        {"$set": {"version": PRODUCT_SCHEMA_VERSION, "scope": scope}},
        upsert=True,
    )


# --- Generation rows ---------------------------------------------------------


def generation_document(
    collection: str, generation_id: str, row: Mapping[str, Any]
) -> dict[str, Any]:
    """Turn one product (text times) into its stored, content-hashed document."""
    identity = [row["domain"], row["hour"]] if collection == SUMMARIES else row["key"]
    times = {HOURLY: "hour_start", WEATHER: "valid_time", SUMMARIES: "hour"}
    field = times[collection]
    return {
        "_id": digest([generation_id, identity]),
        "schema_version": PRODUCT_SCHEMA_VERSION,
        "generation_id": generation_id,
        "content_sha256": digest(dict(row)),
        **row,
        field: None if row[field] is None else datetime.fromisoformat(row[field]),
    }


def write_rows(
    database: Any, collection: str, generation_id: str, rows: Iterable[Mapping[str, Any]]
) -> dict[str, int]:
    """Insert a partition's rows; count rows and disagreements with stored ones."""
    stats = {"rows": 0, "conflicts": 0}
    chunk: list[dict[str, Any]] = []

    def flush():
        if not chunk:
            return
        database[collection].bulk_write(
            [
                UpdateOne(
                    {"_id": d["_id"]},
                    {"$setOnInsert": {k: v for k, v in d.items() if k != "_id"}},
                    upsert=True,
                )
                for d in chunk
            ],
            ordered=False,
        )
        stored = {
            d["_id"]: d["content_sha256"]
            for d in database[collection].find(
                {"_id": {"$in": [d["_id"] for d in chunk]}}, {"content_sha256": 1}
            )
        }
        stats["rows"] += len(chunk)
        stats["conflicts"] += sum(stored.get(d["_id"]) != d["content_sha256"] for d in chunk)
        chunk.clear()

    for row in rows:
        chunk.append(generation_document(collection, generation_id, row))
        if len(chunk) >= WRITE_CHUNK:
            flush()
    flush()
    return stats


def write_partition(
    rows: Iterable[Any], *, uri: str, database: str, collection: str, generation_id: str
) -> Iterator[dict[str, int]]:
    """Spark ``mapPartitions`` adapter: one client per executor partition."""
    from database import MongoDB

    iterator = iter(rows)
    first = next(iterator, None)
    if first is None:
        return

    def products():
        yield first.asDict(recursive=True)
        for row in iterator:
            yield row.asDict(recursive=True)

    with MongoDB(uri, database) as repository:
        yield write_rows(repository.db, collection, generation_id, products())


# --- Generation lifecycle ----------------------------------------------------


def pointer_id(scope: str, run_id: str, rule_version: str) -> str:
    return f"{scope}|{run_id}|{rule_version}"


def active_pointer(
    database: Any, scope: str, run_id: str, rule_version: str
) -> dict[str, Any] | None:
    return database.active_generations.find_one({"_id": pointer_id(scope, run_id, rule_version)})


def begin_generation(
    database: Any, generation_id: str, manifest: Mapping[str, Any]
) -> dict[str, Any]:
    """Start, resume or recognize a build. Check ``status`` in the result.

    A validated generation is returned unchanged: there is nothing left to build.
    A crashed or failed one is taken over with a new owner token, which fences the
    previous attempt out of every later transition.
    """
    scope, run_id, rule = manifest["scope"], manifest["run_id"], manifest["rule_version"]
    owner = uuid.uuid4().hex
    active = active_pointer(database, scope, run_id, rule)
    previous = None if active is None else active["generation_id"]
    document = {
        "_id": generation_id,
        "schema_version": PRODUCT_SCHEMA_VERSION,
        "scope": scope,
        "run_id": run_id,
        "rule_version": rule,
        "status": "building",
        "manifest": dict(manifest),
        "input_sha256": manifest["input_sha256"],
        "owner": owner,
        "attempts": 1,
        "expected_previous": previous,
        "counts": None,
        "transport": None,
        "error": None,
        "created_at": now(),
        "updated_at": now(),
    }
    try:
        database.batch_generations.insert_one(document)
        return document
    except DuplicateKeyError:
        pass
    existing = database.batch_generations.find_one({"_id": generation_id})
    if existing["input_sha256"] != manifest["input_sha256"]:
        raise GenerationError(
            f"generation {generation_id!r} was built from different input; use a new name"
        )
    if existing["status"] == "validated":
        return existing
    taken = database.batch_generations.find_one_and_update(
        {"_id": generation_id, "owner": existing["owner"],
         "status": {"$in": ["building", "failed"]}},
        {"$set": {"status": "building", "owner": owner, "expected_previous": previous,
                  "error": None, "updated_at": now()},
         "$inc": {"attempts": 1}},
        return_document=ReturnDocument.AFTER,
    )
    if taken is None:
        raise GenerationError(f"generation {generation_id!r} changed while being resumed")
    return taken


def validate_generation(
    database: Any,
    generation: Mapping[str, Any],
    counts: Mapping[str, int],
    transport: Mapping[str, int] | None = None,
) -> None:
    """Mark a build validated once the stored rows match what was computed."""
    for collection in GENERATION_ROWS:
        stored = database[collection].count_documents({"generation_id": generation["_id"]})
        if stored != counts[collection]:
            raise GenerationError(
                f"{collection} holds {stored} rows of {generation['_id']!r}, "
                f"expected {counts[collection]}"
            )
    result = database.batch_generations.update_one(
        {"_id": generation["_id"], "owner": generation["owner"], "status": "building"},
        {"$set": {"status": "validated", "counts": dict(counts),
                  "transport": dict(transport or {}), "updated_at": now()}},
    )
    if not result.matched_count:
        raise GenerationError(f"another attempt took over generation {generation['_id']!r}")


def fail_generation(database: Any, generation: Mapping[str, Any], error: str) -> None:
    """Record a failure, unless another attempt already owns the generation."""
    database.batch_generations.update_one(
        {"_id": generation["_id"], "owner": generation["owner"], "status": "building"},
        {"$set": {"status": "failed", "error": error[:2000], "updated_at": now()}},
    )


def cutoff_covers(outer: Iterable[Mapping[str, Any]], inner: Iterable[Mapping[str, Any]]) -> bool:
    """Whether ``outer`` contains every offset range of ``inner``."""
    ranges = {(c["topic"], c["topic_epoch"], c["partition"]): c for c in outer}
    for entry in inner:
        held = ranges.get((entry["topic"], entry["topic_epoch"], entry["partition"]))
        if (
            held is None
            or held["start_offset"] > entry["start_offset"]
            or held["end_offset"] < entry["end_offset"]
        ):
            return False
    return True


def _validated(database: Any, generation_id: str) -> dict[str, Any]:
    generation = database.batch_generations.find_one({"_id": generation_id})
    if generation is None or generation["status"] != "validated":
        raise GenerationError(f"generation {generation_id!r} is not validated")
    return generation


def _swap(database: Any, generation: Mapping[str, Any], pointer: Mapping[str, Any] | None) -> None:
    """Compare-and-swap; ``revision`` also detects A -> B -> A."""
    fields = {
        "schema_version": PRODUCT_SCHEMA_VERSION,
        "scope": generation["scope"],
        "run_id": generation["run_id"],
        "rule_version": generation["rule_version"],
        "generation_id": generation["_id"],
        "manifest": {k: v for k, v in generation["manifest"].items() if k != "files"},
        "activated_at": now(),
    }
    identity = pointer_id(generation["scope"], generation["run_id"], generation["rule_version"])
    if pointer is None:
        try:
            database.active_generations.insert_one({"_id": identity, "revision": 1, **fields})
        except DuplicateKeyError as error:
            raise PublicationLost("another generation was activated first") from error
        return
    result = database.active_generations.update_one(
        {"_id": identity, "generation_id": pointer["generation_id"],
         "revision": pointer["revision"]},
        {"$set": {**fields, "revision": pointer["revision"] + 1}},
    )
    if not result.matched_count:
        raise PublicationLost("another generation was activated first")


def activate_generation(database: Any, generation_id: str, *, expected: str | None) -> None:
    """Make a validated generation active if ``expected`` still is.

    ``expected`` is the generation seen active when the build began (None for the
    first). Losing raises ``PublicationLost``; re-evaluate and pass the new active ID.
    A generation that would drop already published input is refused. The first
    activation of a scope/run also promotes its rule version; a later rule version
    stays unserved until ``promote_rule``.
    """
    generation = _validated(database, generation_id)
    scope, run_id, rule = (generation[f] for f in ("scope", "run_id", "rule_version"))
    pointer = active_pointer(database, scope, run_id, rule)
    current = None if pointer is None else pointer["generation_id"]
    if current != generation_id:
        if current != expected:
            raise PublicationLost(f"expected {expected!r} to be active, found {current!r}")
        if pointer is not None and not cutoff_covers(
            generation["manifest"]["cutoff"], pointer["manifest"]["cutoff"]
        ):
            raise GenerationError(
                f"{generation_id!r} does not cover the input of active {current!r}"
            )
        _swap(database, generation, pointer)
    try:
        database.promoted_rules.insert_one(
            {"_id": f"{scope}|{run_id}", "schema_version": PRODUCT_SCHEMA_VERSION,
             "scope": scope, "run_id": run_id, "rule_version": rule}
        )
    except DuplicateKeyError:
        pass


def rollback_generation(database: Any, generation_id: str, *, expected: str) -> None:
    """Re-select an earlier validated generation without reviving replaced values.

    Allowed when the target saw at least the active generation's input, or when the
    speed layer has applied all of that input: then every key that changed after the
    target's cutoff has a dependency record, so the resolver will not serve the
    target's old row for it. Anything else could show a retracted reading again.
    """
    generation = _validated(database, generation_id)
    scope, run_id, rule = (generation[f] for f in ("scope", "run_id", "rule_version"))
    pointer = active_pointer(database, scope, run_id, rule)
    if pointer is None or pointer["generation_id"] != expected:
        raise PublicationLost(f"{expected!r} is not the active generation")
    if generation_id == expected:
        return
    from database.serving import speed_covers

    if not cutoff_covers(
        generation["manifest"]["cutoff"], pointer["manifest"]["cutoff"]
    ) and not speed_covers(database, scope, run_id, pointer["manifest"]["cutoff"]):
        raise GenerationError(
            "rollback refused: the target misses input that is already served and the "
            "speed layer has not applied it"
        )
    _swap(database, generation, pointer)


def promoted_rule(database: Any, scope: str, run_id: str) -> str | None:
    document = database.promoted_rules.find_one({"_id": f"{scope}|{run_id}"})
    return None if document is None else document["rule_version"]


def promote_rule(
    database: Any, scope: str, run_id: str, rule_version: str, *, expected: str
) -> None:
    """Explicitly switch the served rule version after a side-by-side comparison.

    The new rule's active generation must cover the old one's input, so promotion
    cannot bring back a value that newer input already replaced.
    """
    target = active_pointer(database, scope, run_id, rule_version)
    if target is None:
        raise GenerationError(f"{rule_version} has no active generation for {scope}/{run_id}")
    current = active_pointer(database, scope, run_id, expected)
    if current is not None and not cutoff_covers(
        target["manifest"]["cutoff"], current["manifest"]["cutoff"]
    ):
        raise GenerationError(f"the {rule_version} generation does not cover {expected}'s input")
    result = database.promoted_rules.update_one(
        {"_id": f"{scope}|{run_id}", "rule_version": expected},
        {"$set": {"rule_version": rule_version}},
    )
    if not result.matched_count:
        raise PublicationLost(f"{expected} is not the promoted rule version")
