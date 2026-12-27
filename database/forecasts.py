"""Forecast storage: trained models and their predictions (P7).

Functions take a pymongo-style ``Database``. Forecast documents have their own schema
version (``FORECAST_SCHEMA_VERSION``); the serving (v2), product (v1) and quality (v1)
schemas are unchanged. Live and experiment forecasts live in their own databases and
every document also carries ``scope`` and ``run_id`` (``live`` for the live scope).

``models``       one immutable document per trained model: card, metrics, artifact path,
                 the promotion outcome and which model is currently served
``predictions``  one document per ``(scope, run, station, origin, horizon, model)``

A model document never changes after registration except for its ``serving`` flag.
A prediction is derived data: writing the same key again replaces it.
"""

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any

from pymongo import UpdateOne

from database.products import check_product_database
from database.quality_schema import LIVE_MARKER_COLLECTIONS, QUALITY_COLLECTIONS
from models import digest

FORECAST_SCHEMA_VERSION = 1
MODELS, PREDICTIONS = "models", "predictions"
SERVING_POLICIES = ("model", "persistence")
QUALITY_STATUSES = ("ok", "degraded", "unavailable")
WRITE_CHUNK = 500
PERSISTENCE_PREFIX = "persistence:"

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
                "schema_version": {"enum": [FORECAST_SCHEMA_VERSION]},
                **properties,
            },
        }
    }


VALIDATORS = {
    MODELS: _validator(
        ["model_id", "scope", "run_id", "created_at", "model_card", "metrics", "promoted",
         "serving", "serving_policy", "artifact_path", "feature_version", "synthetic"],
        {"scope": {"enum": ["live", "experiment"]}, "created_at": _DATE,
         "model_card": {"bsonType": "object"}, "metrics": {"bsonType": "object"},
         "promoted": {"bsonType": "bool"}, "serving": {"bsonType": "bool"},
         "serving_policy": {"enum": list(SERVING_POLICIES)}, "synthetic": {"bsonType": "bool"}},
    ),
    PREDICTIONS: _validator(
        ["scope", "run_id", "station_id", "origin", "horizon_hours", "model_id",
         "trained_model_id", "serving_policy", "prediction_ug_m3", "valid_time", "input_cutoff",
         "produced_at", "quality_status", "feature_version", "content_sha256"],
        {"scope": {"enum": ["live", "experiment"]}, "origin": _DATE, "valid_time": _DATE,
         "input_cutoff": _DATE, "produced_at": _DATE,
         "horizon_hours": {"bsonType": ["int", "long"], "minimum": 1, "maximum": 24},
         "prediction_ug_m3": _NUMBER, "serving_policy": {"enum": list(SERVING_POLICIES)},
         "quality_status": {"enum": list(QUALITY_STATUSES)}},
    ),
}

INDEXES = {
    MODELS: [
        ([("scope", 1), ("run_id", 1), ("created_at", -1)], {}),
        ([("scope", 1), ("run_id", 1), ("serving", 1)], {}),
    ],
    PREDICTIONS: [
        ([("scope", 1), ("run_id", 1), ("station_id", 1), ("origin", 1), ("horizon_hours", 1),
          ("model_id", 1)], {"unique": True}),
        ([("scope", 1), ("run_id", 1), ("model_id", 1), ("station_id", 1), ("origin", -1)], {}),
    ],
}


def now() -> datetime:
    return datetime.now(UTC)


def served_label(trained_model_id: str, policy: str) -> str:
    """The model label a prediction carries: the baseline is never passed off as the model."""
    return trained_model_id if policy == "model" else PERSISTENCE_PREFIX + trained_model_id


def trained_id(label: str) -> str:
    return label.removeprefix(PERSISTENCE_PREFIX)


def initialize_forecasts(database: Any, scope: str) -> None:
    """Create the forecast collections; refuse a database of the other scope."""
    from pymongo.errors import CollectionInvalid

    check_product_database(database.name, scope)
    foreign = set(database.list_collection_names()) & set(
        LIVE_MARKER_COLLECTIONS if scope == "experiment" else QUALITY_COLLECTIONS)
    recorded = database.control.find_one({"_id": "forecast_schema"}) or {}
    if foreign or recorded.get("scope", scope) != scope:
        raise ValueError(f"{database.name!r} holds data of another scope than {scope}")
    if recorded.get("version", 0) > FORECAST_SCHEMA_VERSION:
        raise ValueError("the recorded forecast schema is newer than this code")
    for collection, rule in VALIDATORS.items():
        try:
            database.create_collection(collection, validator=rule, validationLevel="strict")
        except CollectionInvalid:
            database.command("collMod", collection, validator=rule, validationLevel="strict")
    for collection, definitions in INDEXES.items():
        for keys, options in definitions:
            database[collection].create_index(keys, **options)
    database.control.update_one(
        {"_id": "forecast_schema"},
        {"$set": {"version": FORECAST_SCHEMA_VERSION, "scope": scope}}, upsert=True)


# --- Models ------------------------------------------------------------------------------


def model_document(card: Mapping[str, Any], *, scope: str, run_id: str) -> dict[str, Any]:
    """The ``models`` document of a model card written by ``ml.train``."""
    if scope == "live" and run_id != "live":
        raise ValueError("the live scope uses run_id 'live'")
    return {
        "_id": f"{scope}|{run_id}|{card['model_id']}",
        "schema_version": FORECAST_SCHEMA_VERSION,
        "model_id": card["model_id"], "scope": scope, "run_id": run_id,
        "created_at": datetime.fromisoformat(card["created_at"]),
        "model_card": {k: v for k, v in card.items() if k != "api_metrics"},
        "metrics": card["api_metrics"],
        "promoted": bool(card["promotion"]["promoted"]),
        "serving_policy": card["promotion"]["serving_policy"],
        "serving": False,
        "artifact_path": card["artifact_path"],
        "feature_version": card["feature_version"],
        "synthetic": bool(card.get("synthetic")),
    }


def register_model(database: Any, document: Mapping[str, Any]) -> None:
    """Insert a model once; the same model again is a no-op, a different one an error."""
    from pymongo.errors import DuplicateKeyError

    try:
        database[MODELS].insert_one(dict(document))
    except DuplicateKeyError:
        stored = database[MODELS].find_one({"_id": document["_id"]})
        if digest(stored["model_card"]) != digest(document["model_card"]):
            raise ValueError(f"model {document['model_id']!r} is registered with a different card")


def activate_model(database: Any, model_id: str, *, scope: str | None = None,
                   run_id: str | None = None) -> None:
    """Make one registered model the served one of its scope/run; the others stop serving.

    The new flag is set first, so a reader always finds a served model; during the
    switch it may find two and takes the newest (see ``served_model``).
    """
    query: dict[str, Any] = {"model_id": model_id}
    if scope is not None:
        query["scope"] = scope
    if run_id is not None:
        query["run_id"] = run_id
    chosen = database[MODELS].find_one(query)
    if chosen is None:
        raise ValueError(f"model {model_id!r} is not registered")
    database[MODELS].update_one({"_id": chosen["_id"]}, {"$set": {"serving": True}})
    for other in database[MODELS].find(
            {"scope": chosen["scope"], "run_id": chosen["run_id"], "serving": True}):
        if other["_id"] != chosen["_id"]:
            database[MODELS].update_one({"_id": other["_id"]}, {"$set": {"serving": False}})


def served_model(database: Any, scope: str, run_id: str) -> dict[str, Any] | None:
    found = list(database[MODELS].find({"scope": scope, "run_id": run_id, "serving": True}
                                       ).sort([("created_at", -1)]))
    return found[0] if found else None


def find_model(database: Any, model_id: str) -> dict[str, Any] | None:
    found = list(database[MODELS].find({"model_id": trained_id(model_id)}
                                       ).sort([("created_at", -1)]))
    return found[0] if found else None


# --- Predictions ---------------------------------------------------------------------------


def _parse_time(value: Any) -> datetime:
    moment = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if moment.tzinfo is None:
        raise ValueError("prediction timestamps must be timezone-aware")
    return moment.astimezone(UTC)


def prediction_document(row: Mapping[str, Any], *, scope: str, run_id: str) -> dict[str, Any]:
    """One stored prediction from the plain row ``ml.predict`` produces (ISO text times)."""
    if scope == "live" and run_id != "live":
        raise ValueError("the live scope uses run_id 'live'")
    body = {k: v for k, v in row.items()}
    for field in ("origin", "valid_time", "input_cutoff", "produced_at"):
        body[field] = _parse_time(row[field])
    canonical_origin = body["origin"].isoformat(timespec="microseconds")
    key = [scope, run_id, row["station_id"], canonical_origin, row["horizon_hours"], row["model_id"]]
    serializable = {
        k: (v.astimezone(UTC).isoformat(timespec="microseconds") if isinstance(v, datetime) else v)
        for k, v in row.items()
    }
    return {
        "_id": digest(key), "schema_version": FORECAST_SCHEMA_VERSION,
        "scope": scope, "run_id": run_id, "content_sha256": digest(serializable), **body,
    }


def write_predictions(database: Any, rows: Iterable[Mapping[str, Any]], *, scope: str,
                      run_id: str) -> int:
    """Upsert predictions (same key -> replaced); returns the number written."""
    written = 0
    chunk: list[Any] = []

    def flush() -> None:
        nonlocal written
        if chunk:
            database[PREDICTIONS].bulk_write(chunk, ordered=False)
            written += len(chunk)
            chunk.clear()

    for row in rows:
        document = prediction_document(row, scope=scope, run_id=run_id)
        identity = document.pop("_id")
        chunk.append(UpdateOne({"_id": identity}, {"$set": document}, upsert=True))
        if len(chunk) >= WRITE_CHUNK:
            flush()
    flush()
    return written


def latest_origin(database: Any, scope: str, run_id: str, station_id: str, model_id: str
                  ) -> datetime | None:
    document = database[PREDICTIONS].find_one(
        {"scope": scope, "run_id": run_id, "station_id": station_id, "model_id": model_id},
        sort=[("origin", -1)])
    return None if document is None else document["origin"]


def predicted_stations(database: Any, scope: str, run_id: str, model_id: str) -> list[str]:
    """Stations with at least one numeric prediction of this model label."""
    return sorted(database[PREDICTIONS].distinct("station_id", {
        "scope": scope, "run_id": run_id, "model_id": model_id,
        "prediction_ug_m3": {"$ne": None}}))


def read_predictions(database: Any, scope: str, run_id: str, station_id: str, model_id: str,
                     origin: datetime, horizon: int | None = None) -> list[dict[str, Any]]:
    query: dict[str, Any] = {"scope": scope, "run_id": run_id, "station_id": station_id,
                             "model_id": model_id, "origin": origin}
    if horizon is not None:
        query["horizon_hours"] = horizon
    return sorted(database[PREDICTIONS].find(query), key=lambda d: d["horizon_hours"])

