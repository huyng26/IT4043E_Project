"""Reconciled reads: one answer per product key from batch and speed results.

Reader: ``ServingResolver``. Writer side, for the future speed job (P4):
``register_change`` -> write facts -> ``mark_applied`` -> ``begin_recompute`` ->
``publish_speed``, then ``advance_frontier`` after each completed micro-batch.

Each changed key has one ``key_dependencies`` document with

* ``input_version``: grows with every registered change;
* ``pending``: changes registered but not yet fully written as facts;
* ``offsets``: highest affecting offset per topic/epoch/partition;
* ``catalog_version``/``mapping_version``: context the key now requires, if any;
* ``speed``: per rule version, the product and the ``input_version`` it was computed at.

Keeping the speed product inside this document makes "publish only if nothing
changed" a single atomic update, and lets a reader see the product and its validity
together. Change records are rule-independent, so promoting another rule version
cannot hide a pending correction.

A batch row is served only if nothing is pending and the active generation's cutoff
and context cover the key's dependencies. Otherwise a speed row is served only if it
was computed at the current version and the speed layer has applied at least the
batch's input. Otherwise the key is ``recomputing`` with a null value: an outdated
number is never returned as current.
"""

import functools
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

from pymongo import UpdateOne
from pymongo.errors import BulkWriteError, DuplicateKeyError, PyMongoError

from database.products import (
    HOURLY,
    SUMMARIES,
    WEATHER,
    active_pointer,
    now,
    promoted_rule,
)
from models import digest
from streaming.products import (
    LIVE_RUN_ID,
    PRODUCT_SCHEMA_VERSION,
    RULE_VERSIONS,
    order_text,
    pm25_key,
    product_topics,
    weather_key,
)
from streaming.quality.contracts_v2 import DOMAINS

MAX_PAGE = 1000
READ_ATTEMPTS = 3
LATEST_CHUNK = 200
LATEST_MAX_ROWS = 2400  # 100 days of hours


class ServingUnavailable(RuntimeError):
    """The serving store could not be read."""


class UnknownRun(LookupError):
    """No such experiment run."""


# --- Writer side (used by the speed job, P4) ----------------------------------


def pm25_ref(station_id: str, hour: datetime) -> dict[str, Any]:
    return {"key": pm25_key(station_id, hour), "family": "pm25", "entity_id": station_id,
            "time": _aware(hour, "hour"), "model": ""}


def weather_ref(location_id: str, model: str, valid_time: datetime) -> dict[str, Any]:
    return {"key": weather_key(location_id, model, valid_time), "family": "weather",
            "entity_id": location_id, "time": _aware(valid_time, "valid_time"), "model": model}


def _dependency_id(scope: str, run_id: str, key: str) -> str:
    return digest([scope, run_id, key])


def _partition_field(topic: str, topic_epoch: str, partition: int) -> str:
    """A safe MongoDB field name; topics may contain dots."""
    return quote(f"{topic}|{topic_epoch}|{partition}", safe="").replace(".", "%2E")


def _frontier_id(scope: str, run_id: str) -> str:
    return f"{scope}|{run_id}"


_DUPLICATE_KEY = 11000


def _registration(scope, run_id, ref, change_id, update) -> tuple[dict, dict]:
    """Filter and update (an upsert) that register one change of one key."""
    changes = {
        **update,
        "$inc": {"input_version": 1},
        "$addToSet": {"pending": change_id},
        "$set": {**update.get("$set", {}), "dirty": True},
        "$setOnInsert": {"schema_version": PRODUCT_SCHEMA_VERSION, "scope": scope,
                         "run_id": run_id, **ref},
    }
    return {"_id": _dependency_id(scope, run_id, ref["key"]),
            "pending": {"$ne": change_id}}, changes


def _register(database, scope, run_id, ref, change_id, update) -> None:
    query, changes = _registration(scope, run_id, ref, change_id, update)
    identity = query["_id"]
    for _ in range(10):
        try:
            database.key_dependencies.update_one(query, changes, upsert=True)
            return
        except DuplicateKeyError:
            # Either this change is already pending (a retry), or another writer
            # created the document first; only the second case needs another try.
            if database.key_dependencies.find_one({"_id": identity, "pending": change_id}):
                return
    raise RuntimeError(f"could not register a change of {ref['key']}")


def register_change(
    database: Any, *, scope: str, run_id: str, ref: Mapping[str, Any],
    topic: str, topic_epoch: str, partition: int, offset: int,
) -> str:
    """Durably mark a key changed *before* its facts are written; return the change ID."""
    return register_changes(
        database, scope=scope, run_id=run_id, refs=[ref], topic=topic, topic_epoch=topic_epoch,
        partition=partition, offset=offset)


def register_changes(
    database: Any, *, scope: str, run_id: str, refs: Iterable[Mapping[str, Any]],
    topic: str, topic_epoch: str, partition: int, offset: int,
) -> str:
    """``register_change`` for every key one record affects, with one journaled write.

    Returns only when all keys are durably marked. The write is not atomic across keys:
    after a crash some may be marked, which is safe because the fact is not written yet
    and the retried record registers the same change ID again.
    """
    change_id = f"{topic}|{topic_epoch}|{partition}|{offset}"
    update = {"$max": {f"offsets.{_partition_field(topic, topic_epoch, partition)}": offset}}
    refs = list(refs)
    if not refs:
        return change_id
    try:
        database.key_dependencies.bulk_write(
            [UpdateOne(*_registration(scope, run_id, ref, change_id, update), upsert=True)
             for ref in refs], ordered=False)
    except BulkWriteError as error:
        failures = error.details.get("writeErrors", [])
        if (not failures or error.details.get("writeConcernErrors")
                or any(f["code"] != _DUPLICATE_KEY for f in failures)):
            raise
        # Already pending (a retry) or created by another writer: settle those one by one.
        for failure in failures:
            _register(database, scope, run_id, refs[failure["index"]], change_id, update)
    return change_id


def register_context_change(
    database: Any, *, scope: str, run_id: str, ref: Mapping[str, Any],
    catalog_version: str | None = None, mapping_version: str | None = None,
) -> str:
    """Mark a key changed because its catalog or station-weather mapping changed."""
    versions = {name: value for name, value in (
        ("catalog_version", catalog_version), ("mapping_version", mapping_version)
    ) if value is not None}
    if not versions:
        raise ValueError("a context change needs a catalog or mapping version")
    change_id = "context|" + digest(versions)
    _register(database, scope, run_id, ref, change_id, {"$set": versions})
    return change_id


def mark_applied(database: Any, *, scope: str, run_id: str, key: str, change_id: str) -> None:
    """The change's facts are durably written. Safe to repeat."""
    mark_all_applied(database, scope=scope, run_id=run_id, keys=[key], change_id=change_id)


def mark_all_applied(
    database: Any, *, scope: str, run_id: str, keys: Iterable[str], change_id: str
) -> None:
    """``mark_applied`` for every key of one change, with one journaled write."""
    operations = [UpdateOne({"_id": _dependency_id(scope, run_id, key)},
                            {"$pull": {"pending": change_id}}) for key in keys]
    if operations:
        database.key_dependencies.bulk_write(operations, ordered=False)


def begin_recompute(
    database: Any, *, scope: str, run_id: str, key: str
) -> dict[str, Any] | None:
    """Capture the version to recompute at, or None while fact writes are pending.

    Read the key's complete current facts only *after* this call.
    """
    return database.key_dependencies.find_one(
        {"_id": _dependency_id(scope, run_id, key), "pending": []},
        {"input_version": 1, "catalog_version": 1, "mapping_version": 1},
    )


def publish_speed(
    database: Any, *, scope: str, run_id: str, rule_version: str,
    input_version: int, product: Mapping[str, Any],
) -> bool:
    """Store a speed product if its captured version is still current.

    ``product`` is the result of ``streaming.products.pm25_hour_product`` or
    ``weather_product``. False means an input changed meanwhile: recompute.
    """
    if rule_version not in RULE_VERSIONS:
        raise ValueError(f"rule version must be one of {RULE_VERSIONS}")
    result = database.key_dependencies.update_one(
        {"_id": _dependency_id(scope, run_id, product["key"]),
         "input_version": input_version, "pending": []},
        {"$set": {
            f"speed.{rule_version}": {"input_version": input_version, "product": dict(product),
                                      "published_at": now()},
            "dirty": False,
        }},
    )
    return bool(result.matched_count)


def dirty_keys(database: Any, *, scope: str, run_id: str, limit: int = 1000) -> Iterator[str]:
    """Keys whose speed product still has to be recomputed (retry work list)."""
    for document in database.key_dependencies.find(
        {"scope": scope, "run_id": run_id, "dirty": True}, {"key": 1}
    ).limit(limit):
        yield document["key"]


def advance_frontier(
    database: Any, *, scope: str, run_id: str, offsets: Iterable[Mapping[str, Any]]
) -> None:
    """Record the applied prefix per partition (``end_offset`` inclusive).

    Call only when *every* record up to it has been registered and applied, i.e.
    after a whole micro-batch, never from a single executor.
    """
    applied = {
        "applied." + _partition_field(o["topic"], o["topic_epoch"], o["partition"]): o["end_offset"]
        for o in offsets
    }
    if applied:
        database.speed_frontiers.update_one(
            {"_id": _frontier_id(scope, run_id)},
            {"$max": applied, "$setOnInsert": {
                "schema_version": PRODUCT_SCHEMA_VERSION, "scope": scope, "run_id": run_id}},
            upsert=True,
        )


def _frontier(database: Any, scope: str, run_id: str) -> dict[str, int]:
    return (database.speed_frontiers.find_one({"_id": _frontier_id(scope, run_id)}) or {}).get(
        "applied", {}
    )


def _frontier_covers(
    frontier: Mapping[str, int], scope: str, cutoff: Iterable[Mapping[str, Any]]
) -> bool:
    topics = product_topics(scope)
    return all(
        frontier.get(_partition_field(c["topic"], c["topic_epoch"], c["partition"]), -1)
        >= c["end_offset"]
        for c in cutoff
        if c["topic"] in topics
    )


def speed_covers(
    database: Any, scope: str, run_id: str, cutoff: Iterable[Mapping[str, Any]]
) -> bool:
    """Whether the speed layer has applied every product input of a cutoff."""
    return _frontier_covers(_frontier(database, scope, run_id), scope, cutoff)


# --- Reader ------------------------------------------------------------------


def _aware(value: datetime, field: str) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError(f"{field} must be a timezone-aware datetime")
    return value.astimezone(UTC)


def _utc(value: datetime) -> datetime:
    """BSON dates are UTC even when the client was not opened with tz_aware."""
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _reads(method):
    @functools.wraps(method)
    def wrapper(*args, **kwargs):
        try:
            return method(*args, **kwargs)
        except PyMongoError as error:
            raise ServingUnavailable("the serving store cannot be read") from error

    return wrapper


class _Context:
    """One consistent view of which generation a request reads."""

    def __init__(self, database: Any, scope: str, run_id: str):
        self.scope, self.run_id = scope, run_id
        self.rule = promoted_rule(database, scope, run_id) or RULE_VERSIONS[-1]
        pointer = active_pointer(database, scope, run_id, self.rule)
        self.generation_id = None if pointer is None else pointer["generation_id"]
        self.manifest = {} if pointer is None else pointer["manifest"]
        self.ranges = {
            _partition_field(c["topic"], c["topic_epoch"], c["partition"]): c
            for c in self.manifest.get("cutoff", ())
        }
        frontier = _frontier(database, scope, run_id)
        self.speed_covers_batch = _frontier_covers(
            frontier, scope, self.manifest.get("cutoff", ())
        )
        self.speed_ahead = any(
            field not in self.ranges or offset > self.ranges[field]["end_offset"]
            for field, offset in frontier.items()
        )

    def batch_eligible(self, dependency: Mapping[str, Any] | None) -> bool:
        if self.generation_id is None:
            return False
        if dependency is None:
            return True
        if dependency["pending"]:
            return False
        for field in ("catalog_version", "mapping_version"):
            required = dependency.get(field)
            if required is not None and required != self.manifest.get(field):
                return False
        for field, offset in dependency.get("offsets", {}).items():
            held = self.ranges.get(field)
            if held is None or not held["start_offset"] <= offset <= held["end_offset"]:
                return False
        return True

    def speed_product(self, dependency: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
        if dependency is None or dependency["pending"] or not self.speed_covers_batch:
            return None
        speed = dependency.get("speed", {}).get(self.rule)
        if speed is None or speed["input_version"] != dependency["input_version"]:
            return None
        return speed["product"]

    @property
    def cutoff_id(self) -> str | None:
        return self.manifest.get("manifest_id")


_FAMILIES = {
    # family: (batch collection, entity field, time field)
    "pm25": (HOURLY, "station_id", "hour_start"),
    "weather": (WEATHER, "location_id", "valid_time"),
}


class ServingResolver:
    """Read-only resolver over one live or one experiment database."""

    def __init__(self, database: Any):
        self.database = database

    # Public contract ------------------------------------------------------

    @_reads
    def history(self, *, scope, run_id, station_id, start, end, limit, after=None):
        """Hourly PM2.5 rows of ``[start, end)``, oldest first."""
        context = self._context(scope, run_id)
        return self._history(context, "pm25", station_id, start, end, limit, after)

    @_reads
    def weather(self, *, scope, run_id, location_id, start, end, limit, after=None,
                model=None, available_before=None):
        """Weather rows by valid time, each from its newest eligible vintage.

        With ``available_before`` only vintages available strictly before it compete.
        """
        if available_before is not None:
            available_before = order_text(_aware(available_before, "available_before"))
        context = self._context(scope, run_id)
        return self._history(context, "weather", location_id, start, end, limit, after,
                             model=model, available_before=available_before)

    @_reads
    def latest(self, *, scope, run_id, station_id):
        """Newest row, and the newest row with a usable value (they can differ)."""
        context = self._context(scope, run_id)
        observation = usable = before = None
        seen, scanned = [], 0
        while usable is None and scanned < LATEST_MAX_ROWS:
            rows, positions, more = self._page(
                context, "pm25", station_id, None, before, LATEST_CHUNK, newest_first=True
            )
            observation = observation or (rows[0] if rows else None)
            for row in rows:
                seen.append(row)
                if row["usable"]:
                    usable = row
                    break
            scanned += len(positions)
            if not more:
                break
            before = positions[-1][0]
        return {
            # A newer row that is still recomputing could become the latest usable one.
            "status": self._status(context, seen),
            "latest_observation": observation,
            "latest_usable": usable,
        }

    @_reads
    def quality_summary(self, *, scope, run_id, start=None, end=None, domain=None):
        """Counts of the active generation, by domain."""
        if domain is not None and domain not in DOMAINS:
            raise ValueError(f"domain must be one of {DOMAINS}")
        bounds = {}
        if start is not None:
            bounds["$gte"] = start = _aware(start, "start")
        if end is not None:
            bounds["$lt"] = end = _aware(end, "end")
        context = self._context(scope, run_id)
        result = {"status": self._status(context, []), "generation_id": context.generation_id,
                  "rule_version": context.rule, "domains": {}}
        if context.generation_id is None:
            return result
        query: dict[str, Any] = {"generation_id": context.generation_id}
        if bounds:
            query["hour"] = bounds
        names = DOMAINS if domain is None else (domain,)
        totals = {name: {"deliveries": 0, "accepted": 0, "quarantined": 0, "usable": 0,
                         "repairs": {}, "flags": {}, "quarantine_reasons": {}}
                  for name in names}
        expected = covered = 0
        kinds = {"repair": "repairs", "flag": "flags", "quarantine": "quarantine_reasons"}
        for bucket in self.database[SUMMARIES].find(query):
            total = totals.get(bucket["domain"])
            if total is None:
                continue
            for field in ("deliveries", "accepted", "quarantined", "usable"):
                total[field] += bucket[field]
            for item in bucket["counts"]:
                group = total[kinds[item["kind"]]]
                group[item["name"]] = group.get(item["name"], 0) + item["count"]
            expected += bucket["expected_sensor_hours"]
            covered += bucket["usable_expected_sensor_hours"]
        for name, total in totals.items():
            reason = self._coverage_reason(context, name, start, end, expected)
            total["coverage"] = covered / expected if reason is None else None
            total["coverage_reason"] = reason
        result["domains"] = totals
        if any(total["deliveries"] for total in totals.values()):
            result["status"] = "stale" if context.speed_ahead else "ready"
        return result

    # Implementation -------------------------------------------------------

    @staticmethod
    def _coverage_reason(context, domain, start, end, expected):
        if domain != "pm25":
            return "no_expected_cadence"
        if context.manifest.get("catalog_version") is None:
            return "catalog_not_provided"
        if context.manifest.get("window") is None:
            return "window_not_provided"
        first, last = map(datetime.fromisoformat, context.manifest["window"])
        if (start is not None and start < first) or (end is not None and end > last):
            return "outside_generation_window"
        return None if expected else "cadence_unknown"

    def _context(self, scope, run_id) -> _Context:
        if scope == "live":
            if run_id is not None:
                raise ValueError("run_id must be None for live data")
            return _Context(self.database, scope, LIVE_RUN_ID)
        if scope != "experiment":
            raise ValueError("scope must be live or experiment")
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("experiment reads need a run_id")
        known = {"scope": scope, "run_id": run_id}
        if not (
            self.database.batch_generations.find_one(known)
            or self.database.key_dependencies.find_one(known)
            or self.database.quality_decisions.find_one({"run_id": run_id})
        ):
            raise UnknownRun(run_id)
        return _Context(self.database, scope, run_id)

    def _status(self, context, rows) -> str:
        if any(row["status"] == "recomputing" for row in rows):
            return "recomputing"
        if rows:
            return "ready"
        if context.generation_id is not None:
            return "empty"
        newest = self.database.batch_generations.find_one(
            {"scope": context.scope, "run_id": context.run_id, "rule_version": context.rule},
            sort=[("created_at", -1)],
        )
        return "failed" if newest and newest["status"] == "failed" else "unavailable"

    def _history(self, context, family, entity_id, start, end, limit, after, **options):
        start, end = _aware(start, "start"), _aware(end, "end")
        if start >= end:
            raise ValueError("start must precede end")
        if type(limit) is not int or not 1 <= limit <= MAX_PAGE:
            raise ValueError(f"limit must be between 1 and {MAX_PAGE}")
        result = {"status": "stale", "generation_id": context.generation_id,
                  "cutoff_id": context.cutoff_id, "rows": [], "next_after": None}
        position = None
        if after is not None:
            # generation~time~model: pages never mix two generations.
            try:
                generation, time, model = after.split("~", 2)
                position = _aware(datetime.fromisoformat(time), "after"), model
            except (AttributeError, ValueError) as error:
                raise ValueError("invalid pagination cursor") from error
            if generation != (context.generation_id or ""):
                return result
        rows, positions, more = self._page(
            context, family, entity_id, start, end, limit, after=position, **options
        )
        result["rows"], result["status"] = rows, self._status(context, rows)
        if more:
            time, model = positions[-1]
            result["next_after"] = f"{context.generation_id or ''}~{order_text(time)}~{model}"
        return result

    def _page(self, context, family, entity_id, start, end, limit, *, after=None,
              newest_first=False, model=None, available_before=None):
        """Resolve one page; re-read dependencies afterwards and retry if one moved."""
        for attempt in range(READ_ATTEMPTS):
            dependencies, batch = self._candidates(
                context, family, entity_id, start, end, limit, after, newest_first, model
            )
            positions = sorted(dependencies.keys() | batch.keys(), reverse=newest_first)
            more, positions = len(positions) > limit, positions[:limit]
            identities = {
                position: _dependency_id(context.scope, context.run_id,
                                         self._key(family, entity_id, position))
                for position in positions
            }
            recheck = {
                d["_id"]: (d["input_version"], sorted(d["pending"]))
                for d in self.database.key_dependencies.find(
                    {"_id": {"$in": list(identities.values())}},
                    {"input_version": 1, "pending": 1},
                )
            }
            moved = {
                position for position in positions
                if recheck.get(identities[position]) != self._version(dependencies.get(position))
            }
            if not moved:
                break
        rows = []
        for position in positions:
            row = self._resolve(
                context, family, entity_id, position, dependencies.get(position),
                batch.get(position), available_before, raced=position in moved,
            )
            if row is not None:
                rows.append(row)
        return rows, positions, more

    @staticmethod
    def _version(dependency):
        if dependency is None:
            return None
        return dependency["input_version"], sorted(dependency["pending"])

    @staticmethod
    def _key(family, entity_id, position):
        time, model = position
        return pm25_key(entity_id, time) if family == "pm25" else weather_key(entity_id, model, time)

    def _candidates(self, context, family, entity_id, start, end, limit, after, newest_first,
                    model):
        """Dependency records (read first) and batch rows for one page, by position."""
        collection, entity_field, time_field = _FAMILIES[family]

        def fetch(source, query, time_name):
            time_range = {}
            if start is not None:
                time_range["$gte"] = start
            if end is not None:
                time_range["$lt"] = end
            if time_range:
                query[time_name] = time_range
            if model is not None and family == "weather":
                query["model"] = model
            if after is not None:
                later = [{time_name: {"$gt": after[0]}}]
                if family == "weather":
                    later.append({time_name: after[0], "model": {"$gt": after[1]}})
                query["$or"] = later
            order = [(time_name, -1 if newest_first else 1)]
            if family == "weather":
                order.append(("model", 1))
            return {
                (_utc(d[time_name]), d.get("model", "") if family == "weather" else ""): d
                for d in source.find(query).sort(order).limit(limit + 1)
            }

        dependencies = fetch(
            self.database.key_dependencies,
            {"scope": context.scope, "run_id": context.run_id, "family": family,
             "entity_id": entity_id},
            "time",
        )
        if context.generation_id is None:
            return dependencies, {}
        return dependencies, fetch(
            self.database[collection],
            {"generation_id": context.generation_id, entity_field: entity_id},
            time_field,
        )

    def _resolve(self, context, family, entity_id, position, dependency, batch_row,
                 available_before, *, raced):
        version = 0 if dependency is None else dependency["input_version"]
        source = {"status": "ready", "execution": "batch", "generation_id": context.generation_id,
                  "dependency_version": version, "rule_version": context.rule}
        if raced:
            product = None
        elif context.batch_eligible(dependency):
            if batch_row is None:
                return None  # a covering generation without the row: data is missing
            product = batch_row
        else:
            product = context.speed_product(dependency)
            source.update(execution="speed", generation_id=None)
        if product is None:
            source.update(status="recomputing", execution=None, generation_id=None)
        time, model = position
        key = self._key(family, entity_id, position)
        if family == "pm25":
            return _pm25_row(key, entity_id, time, product, source)
        return _weather_row(key, entity_id, model, time, product, source, available_before)


def _pm25_row(key, station_id, hour, product, source):
    row = {
        "key": key, "station_id": station_id, "hour_start": hour,
        "value_ug_m3": None, "usable": False, "status": "recomputing", "reason": "recomputing",
        "coverage": None, "coverage_reason": "recomputing", "observation_count": 0,
        "warnings": [],
    }
    if product is not None:
        row.update({name: product[name] for name in (
            "value_ug_m3", "usable", "reason", "coverage", "coverage_reason",
            "observation_count", "warnings")})
    return {**row, **source}


def _weather_row(key, location_id, model, valid_time, product, source, available_before):
    vintage = None
    if product is not None:
        vintage = next(
            (v for v in product["vintages"]
             if available_before is None or v["available_at"] < available_before),
            None,
        )
        if vintage is None:
            return None  # nothing was available yet at that moment
    return {
        "key": key, "location_id": location_id, "model": model, "valid_time": valid_time,
        "available_at": None if vintage is None else datetime.fromisoformat(vintage["available_at"]),
        "variables": {} if vintage is None else {
            v["name"]: {"value": v["value"], "unit": v["unit"], "usable": v["usable"],
                        "flags": list(v["flags"])}
            for v in vintage["variables"]
        },
        **source,
    }
