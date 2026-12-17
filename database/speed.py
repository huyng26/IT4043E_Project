"""Storage of the distributed speed layer (P4): facts, batch metrics, run catalog.

Functions take a pymongo-style ``Database``; ``database.MongoDB`` stays the
connection boundary (``MongoDB(...).db``). Serving state itself (dependencies,
frontiers, speed products) is in ``database.serving`` and ``database.products``.

``speed_facts``      one row per decided delivery that can change a product
                     (live and experiment). Insert-only: a retry or a repeated
                     delivery rewrites nothing. Correctness state, no TTL.
``speed_batches``    one metrics document per micro-batch (schema below). The only
                     collection here with a TTL, because nothing is derived from it.
``speed_rejections`` experiment records the shared rules could not process at all
                     (``quality_rejections`` only admits the three transport reasons).
``experiment_runs``  experiment database only: one immutable document per run.

A fact stores the decision (canonical JSON, so it round-trips exactly) next to a few
indexed copies. Products are always recomputed from these decisions with the same
functions as the batch layer, so the speed layer cannot drift from the batch rules.

``speed_batches`` document (schema_version 1)::

    _id            BSON ObjectId (monitoring reads its timestamp for staleness checks)
    batch_key      unique "<query>|<checkpoint_version>|<batch_id>"
    scope, run_id, rule_version, query, checkpoint_version, batch_id
    attempts       times the batch was (re)run; metrics are those of the last attempt
    started_at, finished_at, duration_seconds
    input_rows     Kafka records in the micro-batch
    outcomes       {accepted, quarantined, rejected, other_run, not_processed, conflicts}
    decisions      {accepted, quarantined}: records decided, by disposition
    duplicates     decided records whose fact/decision was already stored (replays count)
    projection_rejections   live: strict source-envelope rejections (stream_rejections)
    keys           {affected, recomputed, published, retry_stale, pending, failed, dirty_retried}
    dirty_backlog  keys still waiting for a published product after the batch
    max_source_age_seconds  newest-data age: max(processed - collected) over decided records
    max_processing_lag_seconds / mean_processing_lag_seconds
                   Kafka publication timestamp -> serving write, over affected records
    offsets        [{topic, partition, first_offset, last_offset}]
    created_at     TTL anchor (14 days)
"""

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from bson import ObjectId
from pymongo.errors import CollectionInvalid, DuplicateKeyError

from database.products import check_product_database
from database.quality_schema import LIVE_MARKER_COLLECTIONS, QUALITY_COLLECTIONS
from streaming.products import order_text

SPEED_SCHEMA_VERSION = 1
FACTS, BATCHES = "speed_facts", "speed_batches"
REJECTIONS, RUNS = "speed_rejections", "experiment_runs"
BATCH_TTL_SECONDS = 14 * 24 * 3600
WARNING_LOOKBACK_HOURS = 24  # warnings-v1 max_lookback_hours

_STRING = {"bsonType": "string"}
_OBJECT_ID = {"bsonType": "objectId"}
_DATE = {"bsonType": "date"}
_INT = {"bsonType": ["int", "long"]}
_OPTIONAL_STRING = {"bsonType": ["string", "null"]}


def _validator(
    required: list[str],
    properties: Mapping[str, object],
    *,
    id_type: Mapping[str, object] = _STRING,
) -> dict[str, object]:
    return {"$jsonSchema": {
        "bsonType": "object",
        "required": ["_id", "schema_version", *required],
        "properties": {"_id": id_type, "schema_version": {"enum": [SPEED_SCHEMA_VERSION]},
                       **properties},
    }}


VALIDATORS = {
    FACTS: _validator(
        ["scope", "run_id", "rule_version", "domain", "disposition", "decision_json",
         "first_seen_at"],
        {"scope": {"enum": ["live", "experiment"]}, "run_id": _STRING,
         "rule_version": _STRING, "domain": {"enum": ["pm25", "weather"]},
         "disposition": {"enum": ["accepted"]}, "decision_json": _STRING,
         "product_key": _OPTIONAL_STRING, "entity_id": _OPTIONAL_STRING,
         "sensor_id": _OPTIONAL_STRING, "event_time": _OPTIONAL_STRING,
         "first_seen_at": _DATE},
    ),
    BATCHES: _validator(
        ["batch_key", "scope", "run_id", "query", "batch_id", "created_at", "input_rows"],
        {"batch_key": _STRING, "scope": {"enum": ["live", "experiment"]}, "run_id": _STRING,
         "query": _STRING, "batch_id": _INT, "input_rows": _INT, "created_at": _DATE},
        id_type=_OBJECT_ID,
    ),
    REJECTIONS: _validator(
        ["run_id", "rule_version", "topic", "partition", "offset", "reason", "processed_at"],
        {"run_id": _STRING, "topic": _STRING, "partition": _INT, "offset": _INT,
         "reason": {"enum": ["rule_error"]}, "processed_at": _DATE},
    ),
    RUNS: _validator(
        ["run_id", "rule_version", "created_at"],
        {"run_id": _STRING, "rule_version": _STRING, "comparison_id": _OPTIONAL_STRING,
         "mode": {"enum": ["normal", "noisy", None]}, "snapshot_id": _OPTIONAL_STRING,
         "created_at": _DATE},
    ),
}

INDEXES = {
    FACTS: [
        # Recompute one product key from all of its facts.
        ([("scope", 1), ("run_id", 1), ("rule_version", 1), ("product_key", 1)],
         {"name": "by_product_key"}),
        # Warning history of one sensor series.
        ([("scope", 1), ("run_id", 1), ("rule_version", 1), ("domain", 1), ("entity_id", 1),
          ("sensor_id", 1), ("event_time", 1)], {"name": "by_series_time"}),
    ],
    BATCHES: [
        ([("batch_key", 1)], {"name": "by_batch_key", "unique": True}),
        ([("scope", 1), ("run_id", 1), ("query", 1), ("batch_id", -1)], {"name": "by_query"}),
        # Metrics only: expiring them loses monitoring history, never correctness state.
        ([("created_at", 1)], {"name": "ttl", "expireAfterSeconds": BATCH_TTL_SECONDS}),
    ],
    REJECTIONS: [([("run_id", 1), ("reason", 1)], {"name": "run_reason"})],
}

SCOPE_COLLECTIONS = {
    "live": (FACTS, BATCHES),
    "experiment": (FACTS, BATCHES, REJECTIONS, RUNS),
}


def initialize_speed(database: Any, scope: str) -> None:
    """Create this layer's collections; refuse a database of the other scope."""
    check_product_database(database.name, scope)
    foreign = set(database.list_collection_names()) & set(
        LIVE_MARKER_COLLECTIONS if scope == "experiment" else QUALITY_COLLECTIONS
    )
    if foreign:
        raise ValueError(f"{database.name!r} holds data of another scope than {scope}")
    for collection in SCOPE_COLLECTIONS[scope]:
        rule = VALIDATORS[collection]
        try:
            database.create_collection(collection, validator=rule, validationLevel="strict")
        except CollectionInvalid:
            database.command("collMod", collection, validator=rule, validationLevel="strict")
        for keys, options in INDEXES.get(collection, ()):
            database[collection].create_index(keys, **options)


def now() -> datetime:
    return datetime.now(UTC)


def insert_once(collection: Any, document: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
    """Insert unless ``_id`` exists. Returns the stored document and whether this call wrote it."""
    try:
        collection.insert_one(dict(document))
        return dict(document), True
    except DuplicateKeyError:
        return collection.find_one({"_id": document["_id"]}), False


# --- Facts --------------------------------------------------------------------


def insert_fact(database: Any, document: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
    return insert_once(database[FACTS], document)


def key_decisions(
    database: Any, *, scope: str, run_id: str, rule_version: str, key: str
) -> list[str]:
    """``decision_json`` of every stored fact of one product key (complete, not a page)."""
    return [d["decision_json"] for d in database[FACTS].find(
        {"scope": scope, "run_id": run_id, "rule_version": rule_version, "product_key": key})]


def series_decisions(
    database: Any, *, scope: str, run_id: str, rule_version: str, station_id: str,
    sensor_ids: Iterable[str], hour: str,
) -> list[str]:
    """Earlier facts of the sensors' series that warnings-v1 may use (24 h lookback)."""
    start = order_text(datetime.fromisoformat(hour) - timedelta(hours=WARNING_LOOKBACK_HOURS))
    return [d["decision_json"] for d in database[FACTS].find(
        {"scope": scope, "run_id": run_id, "rule_version": rule_version, "domain": "pm25",
         "entity_id": station_id, "sensor_id": {"$in": sorted(set(sensor_ids))},
         "event_time": {"$gte": start, "$lte": hour}})]


# --- Dependencies (reads of ``database.serving`` state) -----------------------


def dependency(database: Any, *, scope: str, run_id: str, key: str) -> dict[str, Any] | None:
    from database.serving import _dependency_id

    return database.key_dependencies.find_one({"_id": _dependency_id(scope, run_id, key)})


def _ref(document: Mapping[str, Any]) -> dict[str, Any]:
    time = document["time"]
    return {"key": document["key"], "family": document["family"],
            "entity_id": document["entity_id"],
            "time": time if time.tzinfo else time.replace(tzinfo=UTC),
            "model": document.get("model", "")}


def dirty_refs(database: Any, *, scope: str, run_id: str, limit: int) -> list[dict[str, Any]]:
    """Keys whose speed product still has to be recomputed (the retry work list)."""
    return [_ref(d) for d in database.key_dependencies.find(
        {"scope": scope, "run_id": run_id, "dirty": True}).limit(limit)]


def dirty_count(database: Any, *, scope: str, run_id: str) -> int:
    return database.key_dependencies.count_documents(
        {"scope": scope, "run_id": run_id, "dirty": True})


def downstream_refs(
    database: Any, *, scope: str, run_id: str, station_id: str, hour: datetime
) -> list[dict[str, Any]]:
    """Existing station-hour keys after ``hour`` whose warnings may read this hour."""
    upper = hour + timedelta(hours=WARNING_LOOKBACK_HOURS)
    return [_ref(d) for d in database.key_dependencies.find(
        {"scope": scope, "run_id": run_id, "family": "pm25", "entity_id": station_id,
         "time": {"$gt": hour, "$lte": upper}})]


# --- Metrics ------------------------------------------------------------------


def record_batch(database: Any, document: Mapping[str, Any]) -> None:
    """One metrics document per batch; a retried batch replaces its metrics.

    ``_id`` is a BSON ``ObjectId`` (generated on first insert) so monitoring
    scripts can read its timestamp for staleness checks; ``batch_key`` holds the
    deterministic ``<query>|<checkpoint_version>|<batch_id>`` identity.
    """
    batch_key = document["batch_key"]
    fields = {k: v for k, v in document.items()
              if k not in ("_id", "batch_key", "created_at", "schema_version", "attempts")}
    database[BATCHES].update_one(
        {"batch_key": batch_key},
        {"$set": fields, "$inc": {"attempts": 1},
         "$setOnInsert": {"_id": ObjectId(), "batch_key": batch_key,
                          "schema_version": SPEED_SCHEMA_VERSION,
                          "created_at": document["created_at"]}},
        upsert=True,
    )


# --- Experiment run catalog ---------------------------------------------------


def register_experiment_run(
    database: Any, *, run_id: str, rule_version: str, comparison_id: str | None = None,
    mode: str | None = None, snapshot_id: str | None = None,
    injector_version: str | None = None, wrapper_version: int | None = None,
    topic: str | None = None, source: str = "speed-job",
) -> dict[str, Any]:
    """Create the immutable run document, or confirm the stored one agrees.

    The first writer wins and nothing is ever updated. A later writer that disagrees
    on comparison, mode or snapshot is an error, not a silent overwrite.
    """
    document = {
        "_id": run_id, "schema_version": SPEED_SCHEMA_VERSION, "run_id": run_id,
        "comparison_id": comparison_id, "mode": mode, "snapshot_id": snapshot_id,
        "snapshot_sha256": snapshot_id, "rule_version": rule_version,
        "injector_version": injector_version, "wrapper_version": wrapper_version,
        "topic": topic, "source": source, "created_at": now(),
    }
    stored, _ = insert_once(database[RUNS], document)
    for field in ("comparison_id", "mode", "snapshot_id"):
        if None not in (stored.get(field), document[field]) and stored[field] != document[field]:
            raise ValueError(f"run {run_id!r} is already registered with another {field}")
    return stored


def register_station(
    database: Any, station_id: str, weather_location_id: str | None = None
) -> None:
    """Minimal experiment station-catalog rows read by ``api.repository``.

    Insert-only. The experiment snapshot holds stationary stations by construction;
    names and coordinates are unknown here and stay null.
    """
    database.stations.update_one(
        {"_id": station_id},
        {"$setOnInsert": {
            "schema_version": 2, "source": "openaq", "source_id": station_id.split(":", 1)[-1],
            "name": None, "country_code": None, "locality": None, "timezone": None,
            "is_mobile": False, "geo": None, "parameter_names": ["pm25"],
            "catalog_source": "experiment-run", "first_seen_at": now()}},
        upsert=True,
    )
    if weather_location_id is not None:
        database.station_weather.update_one(
            {"_id": station_id},
            {"$setOnInsert": {"schema_version": 2, "station_id": station_id,
                              "weather_location_id": weather_location_id}},
            upsert=True,
        )

