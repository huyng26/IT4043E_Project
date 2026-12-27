"""Read boundary behind the product routes, and its MongoDB implementation.

Products come only from ``database.serving.ServingResolver`` (P5), imported on
first use: until that module exists, readiness reports it and product reads are
unavailable. Live and experiment scopes use two separate databases, and the
experiment database name must pass ``check_experiment_database``.
"""

import json
import math
import os
import threading
import time
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any, Protocol

from api.errors import Conflict, NotFound, Unavailable
from api.quality import matches, sanitize_decision

# Longest run of decisions examined for one page of filtered examples.
MAX_SCAN = 5000
TOPIC_DOMAINS = {"air_quality_raw": "pm25", "weather_raw": "weather"}
NO_FORECAST = ("No forecast model is available yet: forecasting (phase P7) needs enough real "
               "hourly history and a validated model.")
NO_PREDICTIONS = "No predictions have been written for this station and model yet."
# Prediction quality status -> response status ("degraded" input means older or thinner data).
FORECAST_STATUS = {"ok": "ready", "degraded": "stale", "unavailable": "unavailable"}


class ProductRepository(Protocol):
    """All methods are read-only, keyword-only and bounded.

    ``history``/``weather``/``latest``/``quality_summary`` have the frozen
    resolver shapes (interface C). ``NotFound``, ``Conflict`` and ``Unavailable``
    are the only expected failures.
    """

    demo: bool

    def readiness(self) -> dict[str, dict[str, Any]]: ...
    def run_info(self, *, run_id: str) -> dict[str, Any] | None: ...
    def stations(self, *, scope: str, run_id: str | None, country: str | None,
                 query: str | None, limit: int, after: str | None) -> dict[str, Any]: ...
    def station(self, *, scope: str, run_id: str | None, station_id: str) -> None: ...
    def city_members(self, *, scope: str, run_id: str | None, location_id: str) -> list[str]: ...
    def history(self, **arguments: Any) -> dict[str, Any]: ...
    def latest(self, **arguments: Any) -> dict[str, Any]: ...
    def weather(self, **arguments: Any) -> dict[str, Any]: ...
    def quality_summary(self, **arguments: Any) -> dict[str, Any]: ...
    def quality_records(self, *, scope: str, run_id: str | None, domain: str | None,
                        kind: str | None, reason: str | None, rule_version: str | None,
                        limit: int, after: str | None) -> dict[str, Any]: ...
    def forecasts(self, *, scope: str, run_id: str | None, station_id: str,
                  origin: datetime | None, horizon: int | None, model: str | None
                  ) -> dict[str, Any]: ...
    def forecast_stations(self, *, scope: str, run_id: str | None) -> dict[str, Any]: ...
    def model_metrics(self, *, model_id: str, split: str) -> dict[str, Any]: ...


def forecast_view(document: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "station_id": document["station_id"], "origin": document["origin"],
        "horizon_hours": document["horizon_hours"], "valid_time": document["valid_time"],
        "prediction_ug_m3": document["prediction_ug_m3"], "model_id": document["model_id"],
        "input_cutoff": document.get("input_cutoff"),
        "status": FORECAST_STATUS[document["quality_status"]],
    }


def serving_note(model: Mapping[str, Any]) -> str | None:
    """What a reader must know about the model behind a forecast or metrics page."""
    notes = []
    if model.get("synthetic"):
        notes.append("SYNTHETIC model: not a result")
    if model.get("serving_policy") == "persistence":
        notes.append("serving the persistence baseline: the learned model was not promoted")
    return "; ".join(notes) or None


def metrics_result(model: Mapping[str, Any], model_id: str, split: str) -> dict[str, Any]:
    horizons = (model.get("metrics") or {}).get(split)
    if horizons is None:
        return {"status": "unavailable", "data": None,
                "reason": f"model {model_id} has no {split} metrics"}
    return {"status": "ready", "reason": serving_note(model),
            "data": {"model_id": model_id, "split": split, "horizons": horizons}}


def _latest_pm25(database: Any, station_ids: list[str]) -> dict[str, tuple[float, datetime]]:
    """Newest valid PM2.5 reading per station.

    ``latest_measurements`` only moves for the stations whose hourly history is
    collected. ``source_latest`` holds the hourly OpenAQ scan of every station,
    so it keeps the others current; it wins only when it is strictly newer.
    """
    if not station_ids:
        return {}
    best: dict[str, tuple[float, datetime]] = {}

    def offer(station_id: Any, value: Any, ts: Any) -> None:
        if not station_id or type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value <= 5000:
            return
        if not isinstance(ts, datetime):
            return
        ts = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
        if station_id not in best or ts > best[station_id][1]:
            best[station_id] = (float(value), ts)

    query = {"station_id": {"$in": station_ids}, "parameter": "pm25"}
    for row in database.latest_measurements.find(query):
        value = row.get("value_ug_m3")
        offer(row.get("station_id"), row.get("value") if value is None else value,
              row.get("period_end") or row.get("period_start"))
    for row in database.source_latest.find({**query, "unit": "µg/m³"}):
        offer(row.get("station_id"), row.get("value"), row.get("observed_at"))
    return best


def station_view(
    document: Mapping[str, Any],
    weather_location: str | None,
    latest: tuple[float, datetime] | None = None,
) -> dict[str, Any]:
    point = (document.get("geo") or {}).get("coordinates")
    return {
        "station_id": document["_id"],
        "source": document.get("source") or str(document["_id"]).split(":", 1)[0],
        "name": document.get("name"),
        "country_code": document.get("country_code"),
        "locality": document.get("locality"),
        "timezone": document.get("timezone"),
        "latitude": point[1] if point else None,
        "longitude": point[0] if point else None,
        "weather_location_id": weather_location,
        "latest_pm25_ug_m3": latest[0] if latest else None,
        "latest_pm25_at": latest[1] if latest else None,
    }


class MongoRepository:
    demo = False

    def __init__(self, databases: Mapping[str, Any], *, reasons: Mapping[str, str] | None = None,
                 resolver: Any = None, client: Any = None):
        """``databases`` maps scope to a pymongo-style database.

        A missing scope is unavailable for the stated ``reasons``. ``resolver`` is
        a factory taking a database; by default the P5 resolver. ``client`` is
        the MongoDB client owned by this repository, when it has one.
        """
        self._databases = dict(databases)
        self._reasons = dict(reasons or {})
        self._resolver = resolver
        self._client = client
        self._pm25_station_cache: dict[tuple[str, str | None], tuple[float, list[str] | None]] = {}
        self._cache_lock = threading.Lock()

    @classmethod
    def from_environment(cls, environ: Mapping[str, str] | None = None) -> "MongoRepository":
        environ = os.environ if environ is None else environ
        reasons: dict[str, str] = {}
        try:
            from pymongo import MongoClient
            from pymongo.errors import InvalidName
        except ImportError:
            reason = "the MongoDB driver is not installed"
            return cls({}, reasons={"live": reason, "experiment": reason})
        live = environ.get("MONGO_DATABASE") or "urban_air_quality"
        experiment = environ.get("QUALITY_MONGO_DATABASE")
        if experiment:
            from database.quality_schema import check_experiment_database

            try:
                check_experiment_database(experiment, {**environ, "MONGO_DATABASE": live})
            except ValueError:
                reasons["experiment"] = "QUALITY_MONGO_DATABASE is not a dedicated experiment database"
                experiment = None
        else:
            reasons["experiment"] = "QUALITY_MONGO_DATABASE is not configured"
        try:
            client = MongoClient(
                environ.get("MONGO_URI") or "mongodb://127.0.0.1:27017", tz_aware=True,
                serverSelectionTimeoutMS=3000, connectTimeoutMS=3000, socketTimeoutMS=10000,
            )
        except Exception:  # noqa: BLE001 - a bad URI must not crash or leak into output
            reason = "MONGO_URI is not usable"
            return cls({}, reasons={"live": reason, "experiment": reason})
        databases = {}
        for scope, name, setting in (("live", live, "MONGO_DATABASE"),
                                     ("experiment", experiment, "QUALITY_MONGO_DATABASE")):
            if name is None:
                continue
            try:
                databases[scope] = client[name]
            except InvalidName:
                reasons[scope] = f"{setting} is not a valid MongoDB database name"

        if not databases:
            client.close()
            return cls({}, reasons=reasons)
        return cls(databases, reasons=reasons, client=client)

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None

    # --- Plumbing ---------------------------------------------------------

    def _db(self, scope: str) -> Any:
        if scope not in self._databases:
            raise Unavailable(f"{scope} data is unavailable: {self._reasons.get(scope, 'not configured')}")
        return self._databases[scope]

    def _guard(self, call: Any) -> Any:
        """Run one read; turn driver and resolver failures into public errors."""
        try:
            return call()
        except Exception as error:
            # Matched by name so neither pymongo nor P5 has to be importable here.
            names = {cls.__name__ for cls in type(error).__mro__}
            if "UnknownRun" in names:
                raise NotFound("unknown experiment run", code="unknown_run") from error
            if "ServingUnavailable" in names:
                raise Unavailable("the serving layer is unavailable") from error
            if "PyMongoError" in names:
                raise Unavailable("the database is unavailable") from error
            raise

    def _resolve(self, method: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
        factory = self._resolver_factory()
        database = self._db(arguments["scope"])
        return self._guard(lambda: getattr(factory(database), method)(**arguments))

    def _resolver_factory(self) -> Any:
        if self._resolver is not None:
            return self._resolver
        try:
            from database.serving import ServingResolver
        except ImportError as error:
            raise Unavailable("the serving resolver is not installed") from error
        return ServingResolver

    def readiness(self) -> dict[str, dict[str, Any]]:
        checks: dict[str, dict[str, Any]] = {}
        for scope in ("live", "experiment"):
            try:
                database = self._db(scope)
                self._guard(lambda: database.command("ping"))
                checks[f"{scope}_database"] = {"ok": True, "reason": None}
            except Unavailable as error:
                checks[f"{scope}_database"] = {"ok": False, "reason": error.message}
        try:
            self._resolver_factory()
            checks["serving_resolver"] = {"ok": True, "reason": None}
        except Unavailable as error:
            checks["serving_resolver"] = {"ok": False, "reason": error.message}
        return checks

    # --- Catalog ----------------------------------------------------------

    def run_info(self, *, run_id: str) -> dict[str, Any] | None:
        """Immutable run metadata, when a processor registered the run."""
        document = self._guard(lambda: self._db("experiment").experiment_runs.find_one({"_id": run_id}))
        if not document:
            return None
        return {key: document.get(key) for key in
                ("mode", "comparison_id", "snapshot_id", "rule_version")}

    def _stations_with_pm25(self, database: Any, scope: str, run_id: str | None) -> list[str] | None:
        effective_run = run_id if scope == "experiment" else "live"
        cache_key = (scope, effective_run)
        now_ts = time.monotonic()
        with self._cache_lock:
            cached = self._pm25_station_cache.get(cache_key)
            if cached and now_ts - cached[0] < 30.0:
                return cached[1]
        pm_ids = set(database.speed_facts.distinct(
            "entity_id", {"scope": scope, "run_id": effective_run, "domain": "pm25"}))
        active = database.active_generations.find_one({"scope": scope, "run_id": effective_run})
        if active and active.get("generation_id"):
            gen = active["generation_id"]
            pm_ids |= set(database.batch_hourly_views.distinct("station_id", {"generation_id": gen}))
        result = sorted(pm_ids) if pm_ids else None
        with self._cache_lock:
            self._pm25_station_cache[cache_key] = (time.monotonic(), result)
        return result

    def stations(self, *, scope, run_id, country, query, limit, after):
        database = self._db(scope)
        criteria: dict[str, Any] = {
            "schema_version": 2, "is_mobile": False, "parameter_names": "pm25"}
        if country:
            criteria["country_code"] = country
        if query:
            # A literal, case-insensitive substring; the pattern is fully escaped.
            import re

            criteria["$or"] = [
                {"name": {"$regex": re.escape(query), "$options": "i"}},
                {"locality": {"$regex": re.escape(query), "$options": "i"}},
                {"_id": query},
            ]

        def read():
            allowed = self._stations_with_pm25(database, scope, run_id)
            query_criteria = dict(criteria)
            id_filter: dict[str, Any] = {}
            if allowed is not None:
                id_filter["$in"] = allowed
            if after is not None:
                id_filter["$gt"] = after
            if id_filter:
                query_criteria["_id"] = id_filter
            rows = list(database.stations.find(query_criteria).sort("_id", 1).limit(limit + 1))
            ids = [row["_id"] for row in rows[:limit]]
            mapped = {row["_id"]: row.get("weather_location_id")
                      for row in database.station_weather.find({"_id": {"$in": ids}})}
            latest_map = _latest_pm25(database, ids)
            return rows, mapped, latest_map

        rows, mapped, latest_map = self._guard(read)
        items = [station_view(row, mapped.get(row["_id"]), latest_map.get(row["_id"])) for row in rows[:limit]]
        reason = None
        if not items:
            reason = ("the experiment database has no station catalog" if scope == "experiment"
                      else "no eligible stationary PM2.5 station matches")
        return {"status": "ready" if items else "empty", "reason": reason, "rows": items,
                "next_after": items[-1]["station_id"] if len(rows) > limit else None}

    def station(self, *, scope, run_id, station_id):
        """Reject a station the scope's catalog does not know.

        An experiment database may have no catalog; then there is nothing to check.
        """
        database = self._db(scope)
        found = self._guard(lambda: database.stations.find_one({"_id": station_id}))
        if found is None and (scope == "live" or self._guard(lambda: database.stations.find_one({}))):
            raise NotFound("unknown station", code="unknown_station")

    # --- Products ---------------------------------------------------------

    def city_members(self, *, scope, run_id, location_id):
        """Stations linked to one city grid point (OpenAQ, WAQI and modeled)."""
        database = self._db(scope)
        return self._guard(lambda: sorted(
            row["_id"] for row in database.station_weather.find(
                {"weather_location_id": location_id}, {"_id": 1})))

    def history(self, **arguments):
        result = self._resolve("history", arguments)
        if arguments["scope"] != "live":
            return result
        from database.scans import fill_history

        wanted = {k: v for k, v in arguments.items() if k not in ("scope", "run_id")}
        return self._guard(lambda: fill_history(
            self._db("live"), result, **{"after": None, **wanted}))

    def latest(self, **arguments):
        result = self._resolve("latest", arguments)
        if arguments["scope"] != "live":
            return result
        from database.scans import fill_latest

        return self._guard(lambda: fill_latest(
            self._db("live"), result, station_id=arguments["station_id"]))

    def weather(self, **arguments):
        return self._resolve("weather", arguments)

    def quality_summary(self, **arguments):
        return self._resolve("quality_summary", arguments)

    # --- Forecasts --------------------------------------------------------

    def forecasts(self, *, scope, run_id, station_id, origin, horizon, model):
        """Predictions of the served model (or the named one) for the newest origin."""
        from database import forecasts as store

        database, run = self._db(scope), run_id or "live"

        def read():
            served = None if model else store.served_model(database, scope, run)
            if model is None and served is None:
                return {"status": "unavailable", "reason": NO_FORECAST, "rows": []}
            label = model or store.served_label(served["model_id"], served["serving_policy"])
            when = origin or store.latest_origin(database, scope, run, station_id, label)
            documents = [] if when is None else store.read_predictions(
                database, scope, run, station_id, label, when, horizon)
            if not documents:
                return {"status": "unavailable", "reason": NO_PREDICTIONS, "rows": []}
            note = serving_note(served or store.find_model(database, label) or {})
            return {"status": "ready", "reason": note,
                    "rows": [forecast_view(d) for d in documents]}

        return self._guard(read)

    def forecast_stations(self, *, scope, run_id):
        """Stations the served model has published predictions for."""
        from database import forecasts as store

        database, run = self._db(scope), run_id or "live"

        def read():
            served = store.served_model(database, scope, run)
            if served is None:
                return {"status": "unavailable", "reason": NO_FORECAST, "rows": []}
            label = store.served_label(served["model_id"], served["serving_policy"])
            rows = store.predicted_stations(database, scope, run, label)
            return {"status": "ready" if rows else "unavailable",
                    "reason": serving_note(served) if rows else NO_PREDICTIONS, "rows": rows}

        return self._guard(read)

    def model_metrics(self, *, model_id, split):
        from database import forecasts as store

        def read():
            known = False
            for database in self._databases.values():
                known = known or database[store.MODELS].find_one({}) is not None
                found = store.find_model(database, model_id)
                if found is not None:
                    return metrics_result(found, store.trained_id(model_id), split)
            if known:
                raise NotFound("unknown model", code="unknown_model")
            return {"status": "unavailable", "reason": NO_FORECAST, "data": None}

        return self._guard(read)

    # --- Quality examples -------------------------------------------------

    def quality_records(self, *, scope, run_id, domain, kind, reason, rule_version, limit, after):
        database = self._db(scope)
        if scope == "live":
            return self._live_records(database, domain, kind, reason, limit, after)
        versions = self._guard(
            lambda: sorted(database.quality_decisions.distinct("rule_version", {"run_id": run_id})))
        if not versions:
            raise NotFound("no quality decisions for this run", code="unknown_run")
        if rule_version is None:
            if len(versions) > 1:
                raise Conflict("this run has several rule versions; choose one with rule_version",
                               code="ambiguous_rule_version")
            rule_version = versions[0]
        elif rule_version not in versions:
            raise Conflict("this run was not processed with that rule version",
                           code="rule_version_mismatch")
        criteria: dict[str, Any] = {"run_id": run_id, "rule_version": rule_version}
        if kind == "quarantine":
            criteria["disposition"] = "quarantined"
        elif kind:
            criteria["disposition"] = "accepted"
        if after is not None:
            index, _, identity = after.partition(":")
            position = int(index)
            criteria["$or"] = [
                {"scheduled_release_index": {"$gt": position}},
                {"scheduled_release_index": position, "_id": {"$gt": identity}},
            ]

        def view(document):
            return sanitize_decision(
                json.loads(document["decision_json"]), record_id=document["_id"])

        def read():
            return _scan(
                database.quality_decisions.find(criteria)
                .sort([("scheduled_release_index", 1), ("_id", 1)]).limit(MAX_SCAN + 1),
                view, lambda d: f"{d['scheduled_release_index']}:{d['_id']}",
                lambda r: r["kinds"] and matches(r, domain=domain, kind=kind, reason=reason), limit)

        rows, next_after = self._guard(read)
        return _records_page(rows, next_after, rule_version)

    def _live_records(self, database, domain, kind, reason, limit, after):
        """Live examples are the rejected Kafka records; live facts carry no decisions."""
        if kind not in (None, "quarantine"):
            return {**_records_page([], None, None),
                    "reason": "live processing stores rejections only, not repair decisions"}
        criteria = {} if after is None else {"_id": {"$gt": after}}

        def view(document):
            return {
                **sanitize_decision(
                    {"disposition": "quarantined", "reason": "stream_rejection",
                     "domain": TOPIC_DOMAINS.get(document.get("topic"), "other"),
                     "detail": "rejected by live source validation"},
                    record_id=document["_id"]),
            }

        def read():
            return _scan(database.stream_rejections.find(criteria).sort("_id", 1).limit(MAX_SCAN + 1),
                         view, lambda d: d["_id"],
                         lambda r: matches(r, domain=domain, kind=kind, reason=reason), limit)

        rows, next_after = self._guard(read)
        return _records_page(rows, next_after, None)


def _scan(documents, view, sort_key, keep, limit):
    """Filter a bounded, ordered scan; a short page may still have a next key."""
    rows: list[dict[str, Any]] = []
    last = None
    for number, document in enumerate(documents):
        if len(rows) == limit or number == MAX_SCAN:
            return rows, last
        last = sort_key(document)
        record = view(document)
        if keep(record):
            rows.append(record)
    return rows, None


def _records_page(rows, next_after, rule_version):
    # A bounded scan can match nothing yet still continue.
    empty = not rows and next_after is None
    return {"status": "empty" if empty else "ready", "rows": rows, "next_after": next_after,
            "rule_version": rule_version,
            "reason": "no quality records match" if empty else None}
