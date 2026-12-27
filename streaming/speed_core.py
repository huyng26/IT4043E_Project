"""The speed engine of the Lambda architecture, in plain Python (no Spark).

One engine serves two scopes:

* ``live``: topics ``air_quality_raw``/``weather_raw`` (products) and
  ``source_catalog``/``air_quality_latest`` (projections only), scope ``live``,
  run ``live``, the serving database;
* ``experiment``: the exact topics of ``EXPERIMENT_TOPICS`` for one explicit run, in
  an experiment database, with decisions and receipts as ``streaming.quality``.

``streaming.speed`` distributes the same functions over Spark partitions; this
module is also the executable specification the Spark job is tested against.

Per micro-batch (``ingest`` -> ``recompute`` -> ``finalize``):

1. every record is decided with the shared rules (``streaming.products.decide_record``,
   rules-v2, or rules-v1 for wrapper v1), so speed and batch cannot disagree about a
   record. Live additionally keeps the strict source projections of
   ``streaming.processing`` unchanged;
2. for each product key the decision changes, ``register_changes`` is written *before*
   the fact, then the immutable fact, then ``mark_all_applied``. A decision that is
   already stored under another Kafka position is a duplicate and writes nothing;
3. each affected key (plus the dirty-key retry list) is recomputed from **all** of its
   stored facts: ``begin_recompute`` -> products functions -> ``publish_speed``, which
   refuses when an input changed meanwhile;
4. ``advance_frontier`` records the applied offsets; one ``speed_batches`` document
   and one log line describe the batch.

Nothing here counts anything incrementally: counts in products are derived from the
stored unique facts every time, so retries and duplicate delivery cannot change them.
"""

import json
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from models import canonical_json, digest
from streaming.products import (
    REPORTED_WARNINGS,
    RULE_VERSIONS,
    decide_record,
    fact_from_decision,
    order_text,
    pm25_hour_product,
    product_topics,
    weather_product,
)
from streaming.quality.contracts import REPLAY_TOPIC, decode_wrapper_payload, validate_wrapper
from streaming.quality.contracts_v2 import (
    EXPERIMENT_TOPICS,
    decode_wrapper_v2_payload,
)
from streaming.quality.dispatcher import receipt_document, receipt_id, rejection_document
from streaming.quality.rules import RULE_VERSION as RULES_V1
from streaming.quality.rules import evaluate_payload
from streaming.quality.rules_v2 import select_current_v2
from streaming.quality.warnings import compute_warnings

LIVE_TOPICS = ("air_quality_raw", "weather_raw", "air_quality_latest", "source_catalog")
SPEED_SCHEMA_VERSION = 1
BATCH_METRICS_VERSION = 1

# Counters every partition reports; they only ever add up.
SUM_FIELDS = (
    "input_rows", "accepted", "quarantined", "rejected", "other_run", "not_processed",
    "conflicts", "duplicates", "not_hourly", "projection_rejections", "facts_written",
)
MAX_FIELDS = ("max_source_age_seconds",)


@dataclass(frozen=True)
class SpeedConfig:
    """Everything one job needs on the driver and on executors (small and picklable)."""

    scope: str
    run_id: str
    rule_version: str
    topics: tuple[str, ...]
    epochs: Mapping[str, str]
    query: str
    checkpoint_version: str
    mongo_uri: str = "mongodb://127.0.0.1:27017"
    database: str = "urban_air_quality"
    catalog: tuple[Mapping[str, Any], ...] | None = None  # parsed coverage catalog
    catalog_version: str | None = None
    station_weather: Mapping[str, str] = field(default_factory=dict)
    injector_version: str | None = None
    dirty_limit: int = 1000
    recompute_attempts: int = 3

    def __post_init__(self) -> None:
        if self.scope not in ("live", "experiment"):
            raise ValueError("scope must be live or experiment")
        if self.rule_version not in RULE_VERSIONS:
            raise ValueError(f"rule version must be one of {RULE_VERSIONS}")
        if (self.scope == "live") != (self.run_id == "live"):
            raise ValueError("run_id 'live' belongs to the live scope and only to it")
        if self.scope == "experiment":
            unknown = set(self.topics) - set(EXPERIMENT_TOPICS)
            if unknown or not self.topics:
                raise ValueError(f"experiment topics must come from {EXPERIMENT_TOPICS}")
        elif not set(self.topics) <= set(LIVE_TOPICS) or not self.topics:
            raise ValueError(f"live topics must come from {LIVE_TOPICS}")
        missing = [t for t in self.topics if t in product_topics(self.scope) and t not in self.epochs]
        if missing:
            raise ValueError(f"no topic epoch for {missing}")

    def station_sensors(self, station_id: str) -> list[Mapping[str, Any]] | None:
        if self.catalog is None:
            return None
        return [s for s in self.catalog if s["station_id"] == station_id]


# --- Records -------------------------------------------------------------------


def normalize(row: Any) -> dict[str, Any]:
    record = row.asDict() if hasattr(row, "asDict") else dict(row)
    moment = record.get("timestamp")
    if isinstance(moment, datetime) and moment.tzinfo is None:
        record["timestamp"] = moment.replace(tzinfo=UTC)
    return record


def _wrapper(topic: str, value: bytes) -> dict[str, Any]:
    """The wrapper of a record ``decide_record`` already accepted."""
    wrapper = json.loads(bytes(value).decode("utf-8"))
    if topic == REPLAY_TOPIC:
        return validate_wrapper(wrapper)
    decode_wrapper_v2_payload(wrapper, topic=topic)
    return wrapper


def quality_decision_document(
    wrapper: Mapping[str, Any], decision: Mapping[str, Any], *, processed_at: datetime,
    first_receipt_id: str,
) -> dict[str, Any]:
    """``quality_decisions`` row for a decision of either shape (v1 flat, v2 structured)."""
    rule_version = str(decision["rule_version"])
    identity = decision.get("identity") or {}
    return {
        "_id": digest([wrapper["run_id"], wrapper["delivery_id"], rule_version]),
        "schema_version": 1,
        "kind": "experiment",
        "run_id": wrapper["run_id"],
        "delivery_id": wrapper["delivery_id"],
        "rule_version": rule_version,
        "original_topic": wrapper["original_topic"],
        "original_key": wrapper.get("original_key", wrapper.get("original_key_base64")),
        "source_record_ref": dict(wrapper["source_record_ref"]),
        "payload_sha256": wrapper["payload_sha256"],
        "scheduled_release_index": wrapper["scheduled_release_index"],
        "disposition": decision["disposition"],
        "reason": decision["reason"],
        "usable": decision["usable"],
        "event_id": decision.get("event_id") or identity.get("event_id"),
        "decision_json": canonical_json(decision),
        "first_processed_at": processed_at,
        "first_receipt_id": first_receipt_id,
    }


def fact_document(
    config: SpeedConfig, decision: Mapping[str, Any], fact: Mapping[str, Any],
    ref: Mapping[str, Any], *, delivery_id: str | None, record: Mapping[str, Any],
    seen_at: datetime,
) -> dict[str, Any]:
    """Immutable ``speed_facts`` row. Its ``_id`` depends only on the decision."""
    if delivery_id is not None:
        identity = digest([config.run_id, delivery_id, config.rule_version])
    else:
        identity = digest(["live", config.rule_version, canonical_json(decision)])
    return {
        "_id": identity, "schema_version": SPEED_SCHEMA_VERSION, "scope": config.scope,
        "run_id": config.run_id, "rule_version": config.rule_version,
        "domain": fact["domain"], "disposition": fact["disposition"], "usable": fact["usable"],
        "event_id": fact["event_id"], "product_key": ref["key"],
        "entity_id": ref["entity_id"], "sensor_id": fact.get("sensor_id"),
        "model": ref["model"] or None, "event_time": fact["event_time"],
        "decision_json": canonical_json(decision),
        "first_ref": {f: record[f] for f in ("topic", "partition", "offset")},
        "first_seen_at": seen_at,
    }


def _ref_of(fact: Mapping[str, Any]) -> dict[str, Any] | None:
    """The product key a decided fact belongs to, or None if it feeds no product."""
    from database.serving import pm25_ref, weather_ref

    if fact["disposition"] != "accepted":
        return None
    when = datetime.fromisoformat(fact["event_time"])
    if fact["domain"] == "pm25":
        return pm25_ref(fact["station_id"], when) if fact["hourly"] else None
    return weather_ref(fact["location_id"], fact["model"], when)


def key_tuple(ref: Mapping[str, Any]) -> tuple:
    """A hashable, picklable form of a key reference (Spark shuffles these)."""
    return (ref["key"], ref["family"], ref["entity_id"], order_text(ref["time"]), ref["model"])


def key_ref(item: tuple) -> dict[str, Any]:
    key, family, entity, time, model = item
    return {"key": key, "family": family, "entity_id": entity,
            "time": datetime.fromisoformat(time), "model": model}


# --- Step 1-2: decide and write facts -----------------------------------------------


class _CountingRepository:
    """Counts strict-projection rejections without changing ``EventProcessor``."""

    def __init__(self, repository: Any):
        self._repository = repository
        self.rejections = 0

    def record_stream_rejection(self, record: Any, error: str) -> Any:
        self.rejections += 1
        return self._repository.record_stream_rejection(record, error)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._repository, name)


class Ingestor:
    """Decide and persist the records of one partition; collect bounded metrics."""

    def __init__(
        self, repository: Any, config: SpeedConfig, *, project: bool = True,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ):
        self.repository, self.db, self.config, self.clock = repository, repository.db, config, clock
        self.metrics: Counter = Counter()
        self.max_source_age = 0.0
        self.keys: dict[tuple, datetime | None] = {}  # key -> oldest Kafka publication
        self._projection = None
        if project and config.scope == "live":
            from streaming.processing import EventProcessor

            self._counter = _CountingRepository(repository)
            self._projection = EventProcessor(self._counter)
        self._stations: set[str] = set()
        self._runs: set[str] = set()

    # -- one record
    def process(self, record: Mapping[str, Any]) -> None:
        config = self.config
        self.metrics["input_rows"] += 1
        if self._projection is not None:
            before = self._counter.rejections
            self._projection.process(record)  # strict envelope checks, raw rejections
            self.metrics["projection_rejections"] += self._counter.rejections - before
        result = decide_record(
            record["topic"], record.get("value"), dataset=config.scope, run_id=config.run_id,
            rule_version=config.rule_version,
        )
        outcome = result["outcome"]
        if outcome in ("other_run", "not_processed"):
            self.metrics[outcome] += 1
            return
        if outcome == "rejected":
            self.metrics["rejected"] += 1
            self._reject(record, result)
            return
        decision = result["decision"]
        wrapper, stored, first = None, None, True
        delivery_id = result["delivery_id"]
        processed_at = self.clock()
        if config.scope == "experiment":
            wrapper = _wrapper(record["topic"], record["value"])
            first = self._store_experiment(record, wrapper, decision, processed_at)
            if first is None:  # conflicting redelivery
                self.metrics["conflicts"] += 1
                self.metrics["rejected"] += 1
                return
            self._register_run(record, wrapper)
        self.metrics[decision["disposition"]] += 1
        if decision["disposition"] == "accepted":
            stamps = decision["timestamps"]
            age = (processed_at - _instant(stamps["collected_at"])).total_seconds()
            self.max_source_age = max(self.max_source_age, age)
        fact = fact_from_decision(decision)
        ref = _ref_of(fact)
        if ref is None:
            if not first:
                self.metrics["duplicates"] += 1
            if decision["disposition"] == "accepted":
                self.metrics["not_hourly"] += 1
            return
        document = fact_document(config, decision, fact, ref, delivery_id=delivery_id,
                                 record=record, seen_at=processed_at)
        stored = self.db.speed_facts.find_one({"_id": document["_id"]})
        if stored is not None and stored["first_ref"] != document["first_ref"]:
            self.metrics["duplicates"] += 1  # same decision from another Kafka position
            return
        if wrapper is not None:
            self._register_station(fact)
        self._apply(record, document, ref)

    def _apply(self, record: Mapping[str, Any], document: Mapping[str, Any],
               ref: Mapping[str, Any]) -> None:
        from database import speed
        from database import serving

        config = self.config
        refs = [ref]
        if ref["family"] == "pm25":  # warnings of later hours read this hour's value
            refs += speed.downstream_refs(
                self.db, scope=config.scope, run_id=config.run_id, station_id=ref["entity_id"],
                hour=ref["time"])
        identity = {"scope": config.scope, "run_id": config.run_id}
        position = {"topic": record["topic"], "topic_epoch": config.epochs[record["topic"]],
                    "partition": record["partition"], "offset": record["offset"]}
        # The change is durable before its fact exists; a crash leaves it pending.
        # One grouped write per step: a PM2.5 hour can affect 25 keys, and every separate
        # write waits for the journal.
        change = serving.register_changes(self.db, **identity, refs=refs, **position)
        _, written = speed.insert_fact(self.db, document)
        self.metrics["facts_written"] += written
        serving.mark_all_applied(
            self.db, **identity, keys=[r["key"] for r in refs], change_id=change)
        publication = record.get("timestamp")
        for r in refs:
            held = self.keys.get(key_tuple(r))
            self.keys[key_tuple(r)] = (
                publication if held is None else min(held, publication or held))

    def _store_experiment(self, record, wrapper, decision, processed_at) -> bool | None:
        """Store decision and receipt like ``streaming.quality``; None on a conflict."""
        config = self.config
        shown = decision
        if record["topic"] == REPLAY_TOPIC and config.rule_version == RULES_V1:
            # Keep the v1 decision shape that the v1 evaluators read.
            shown = evaluate_payload(
                decode_wrapper_payload(wrapper), source_topic=str(wrapper["original_topic"]),
                rule_version=RULES_V1)
        this_receipt = receipt_id(record, config.rule_version)
        stored = self.repository.save_quality_decision(quality_decision_document(
            wrapper, shown, processed_at=processed_at, first_receipt_id=this_receipt))
        if stored["payload_sha256"] != wrapper["payload_sha256"]:
            self.repository.record_quality_rejection(rejection_document(
                record, run_id=config.run_id, rule_version=config.rule_version,
                reason="conflicting_redelivery",
                detail="delivery ID was already decided for different payload bytes",
                processed_at=processed_at, delivery_id=str(wrapper["delivery_id"])))
            return None
        self.repository.save_quality_receipt(receipt_document(
            record, wrapper, rule_version=config.rule_version, processed_at=processed_at))
        return stored["first_receipt_id"] == this_receipt

    def _register_run(self, record: Mapping[str, Any], wrapper: Mapping[str, Any]) -> None:
        """Write the immutable ``experiment_runs`` document read by ``api.repository``."""
        from database import speed

        config = self.config
        if config.run_id not in self._runs:
            ref = wrapper.get("source_record_ref") or {}
            speed.register_experiment_run(
                self.db, run_id=config.run_id, rule_version=config.rule_version,
                comparison_id=wrapper.get("comparison_id"), mode=wrapper.get("mode"),
                snapshot_id=ref.get("snapshot_sha256") if wrapper.get("mode") else None,
                injector_version=config.injector_version,
                wrapper_version=wrapper["schema_version"], topic=record["topic"])
            self._runs.add(config.run_id)

    def _register_station(self, fact: Mapping[str, Any]) -> None:
        """Write minimal experiment station-catalog rows read by ``api.repository``."""
        from database import speed

        station = fact.get("station_id")
        if station is not None and station not in self._stations:
            speed.register_station(self.db, station, self.config.station_weather.get(station))
            self._stations.add(station)

    def _reject(self, record: Mapping[str, Any], result: Mapping[str, Any]) -> None:
        from database import speed

        config, now = self.config, self.clock()
        if config.scope == "live":
            self.repository.record_stream_rejection(
                record, f"{result['reason']}: {result.get('detail')}")
        elif result["reason"] == "invalid_wrapper":
            self.repository.record_quality_rejection(rejection_document(
                record, run_id=config.run_id, rule_version=config.rule_version,
                reason="invalid_wrapper", detail=str(result.get("detail")), processed_at=now))
        else:
            document = rejection_document(
                record, run_id=config.run_id, rule_version=config.rule_version,
                reason="rule_error", detail=str(result.get("detail")), processed_at=now,
                delivery_id=result.get("delivery_id"))
            document["schema_version"] = speed.SPEED_SCHEMA_VERSION
            speed.insert_once(self.db[speed.REJECTIONS], document)

    # -- what the partition reports
    def summary(self) -> dict[str, Any]:
        result: dict[str, Any] = {name: int(self.metrics[name]) for name in SUM_FIELDS}
        result["max_source_age_seconds"] = self.max_source_age
        return result

    def emit(self) -> Iterator[tuple]:
        """Tagged, small output rows: one metrics row and one row per affected key."""
        yield ("metrics", self.summary())
        for item, publication in self.keys.items():
            yield ("key", item, publication)


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def ingest_partition(
    rows: Iterable[Any], config: SpeedConfig, repository_factory: Callable[[str, str], Any],
    *, project: bool = True, clock: Callable[[], datetime] | None = None,
) -> Iterator[tuple]:
    """One repository per partition; never holds more than the partition's key set."""
    iterator = iter(rows)
    first = next(iterator, None)
    if first is None:
        return
    options = {} if clock is None else {"clock": clock}
    with repository_factory(config.mongo_uri, config.database) as repository:
        ingestor = Ingestor(repository, config, project=project, **options)
        ingestor.process(normalize(first))
        for row in iterator:
            ingestor.process(normalize(row))
        yield from ingestor.emit()


# --- Step 3: recompute -------------------------------------------------------------


def compute_product(db: Any, config: SpeedConfig, ref: Mapping[str, Any]) -> dict[str, Any]:
    """The product of one key from *all* of its stored facts (never from the batch)."""
    from database import speed

    scope = {"scope": config.scope, "run_id": config.run_id, "rule_version": config.rule_version}
    decisions = [json.loads(text)
                 for text in speed.key_decisions(db, **scope, key=ref["key"])]
    if ref["family"] == "weather":
        facts = [fact_from_decision(d) for d in decisions]
        if not facts:  # explicit empty row: nothing was available for this key
            return {"key": ref["key"], "location_id": ref["entity_id"], "model": ref["model"],
                    "valid_time": order_text(ref["time"]), "vintages": []}
        return weather_product(facts)
    hour, station = order_text(ref["time"]), ref["entity_id"]
    current = select_current_v2(decisions)
    facts = [fact_from_decision(d) for d in current]
    usable_sensors = {f["sensor_id"] for f in facts if f["usable"]}
    warned: dict[str, str] = {}
    if usable_sensors:
        history = [json.loads(t) for t in speed.series_decisions(
            db, **scope, station_id=station, sensor_ids=usable_sensors, hour=hour)]
        report = compute_warnings(select_current_v2([*decisions, *history]))
        warned = {e["event_id"]: e["status"] for e in report["entries"]
                  if e["domain"] == "pm25" and e["status"] in REPORTED_WARNINGS}
    return pm25_hour_product(
        facts, station_id=station, hour=hour, station_sensors=config.station_sensors(station),
        warnings=[warned[f["event_id"]] for f in facts if f["event_id"] in warned],
    )


def recompute_key(
    db: Any, config: SpeedConfig, ref: Mapping[str, Any], *,
    oldest_publication: datetime | None = None,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> tuple[str, float | None]:
    """Recompute and publish one key; returns ``(status, processing lag seconds)``.

    Status: ``published``; ``pending`` (facts still being written: stays dirty);
    ``retry_stale`` (inputs kept changing: stays dirty).
    """
    from database import serving

    identity = {"scope": config.scope, "run_id": config.run_id}
    for _ in range(config.recompute_attempts):
        started = serving.begin_recompute(db, **identity, key=ref["key"])
        if started is None:
            return "pending", None
        if (config.catalog_version is not None and ref["family"] == "pm25"
                and started.get("catalog_version") != config.catalog_version):
            # The product now needs this catalog; that is an input change of its own.
            change = serving.register_context_change(
                db, **identity, ref=ref, catalog_version=config.catalog_version)
            serving.mark_applied(db, **identity, key=ref["key"], change_id=change)
            continue
        product = compute_product(db, config, ref)
        if serving.publish_speed(
            db, **identity, rule_version=config.rule_version,
            input_version=started["input_version"], product=product,
        ):
            lag = None if oldest_publication is None else max(
                0.0, (clock() - oldest_publication).total_seconds())
            return "published", lag
    return "retry_stale", None


def recompute_partition(
    items: Iterable[tuple], config: SpeedConfig, repository_factory: Callable[[str, str], Any],
    *, clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> Iterator[dict[str, Any]]:
    """Recompute ``(key tuple, oldest publication)`` pairs; one summary per partition."""
    iterator = iter(items)
    first = next(iterator, None)
    if first is None:
        return
    summary: Counter = Counter()
    lags: list[float] = []
    with repository_factory(config.mongo_uri, config.database) as repository:
        for item, publication in [first, *iterator]:
            summary["recomputed"] += 1
            try:
                status, lag = recompute_key(
                    repository.db, config, key_ref(item), oldest_publication=publication,
                    clock=clock)
            except Exception as error:  # noqa: BLE001 - one bad key must not stop the batch
                if _is_programming_error(error):
                    raise
                status, lag = "failed", None
            summary[status] += 1
            if lag is not None:
                lags.append(lag)
    yield {**summary, "lags": lags}


def _is_programming_error(error: Exception) -> bool:
    return isinstance(error, (TypeError, AttributeError, NameError, AssertionError))


# --- Step 4: finalize ---------------------------------------------------------------


def merge_ingest(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    total: dict[str, Any] = {name: 0 for name in SUM_FIELDS}
    total.update({name: 0.0 for name in MAX_FIELDS})
    for row in rows:
        for name in SUM_FIELDS:
            total[name] += row[name]
        for name in MAX_FIELDS:
            total[name] = max(total[name], row[name])
    return total


def merge_keys(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    total: Counter = Counter()
    lags: list[float] = []
    for row in rows:
        lags += row.get("lags", [])
        total.update({k: v for k, v in row.items() if k != "lags"})
    return {"recomputed": total["recomputed"], "published": total["published"],
            "retry_stale": total["retry_stale"], "pending": total["pending"],
            "failed": total["failed"], "lags": lags}


# Tiny module-level functions for the RDD stages: pickled by reference, not by value.
def is_metrics(row: tuple) -> bool:
    return row[0] == "metrics"


def is_key(row: tuple) -> bool:
    return row[0] == "key"


def metrics_of(row: tuple) -> dict[str, Any]:
    return row[1]


def key_pair(row: tuple) -> tuple:
    return row[1], row[2]


def oldest(a: datetime | None, b: datetime | None) -> datetime | None:
    return b if a is None else a if b is None else min(a, b)


def reduce_keys(items: Iterable[tuple]) -> dict[tuple, datetime | None]:
    """Distinct keys of all partitions with their oldest publication."""
    result: dict[tuple, datetime | None] = {}
    for item, publication in items:
        held = result.get(item)
        result[item] = publication if held is None else min(held, publication or held)
    return result


def batch_document(
    config: SpeedConfig, batch_id: int, *, ingest: Mapping[str, Any], keys: Mapping[str, Any],
    affected: int, dirty_retried: int, backlog: int, offsets: list[dict[str, Any]],
    started_at: datetime, finished_at: datetime,
) -> dict[str, Any]:
    lags = keys["lags"]
    return {
        "batch_key": f"{config.query}|{config.checkpoint_version}|{batch_id}",
        "schema_version": BATCH_METRICS_VERSION,
        "scope": config.scope, "run_id": config.run_id, "rule_version": config.rule_version,
        "query": config.query, "checkpoint_version": config.checkpoint_version,
        "batch_id": batch_id, "started_at": started_at, "finished_at": finished_at,
        "duration_seconds": round((finished_at - started_at).total_seconds(), 3),
        "input_rows": ingest["input_rows"],
        "outcomes": {name: ingest[name] for name in (
            "accepted", "quarantined", "rejected", "other_run", "not_processed", "conflicts")},
        "decisions": {"accepted": ingest["accepted"], "quarantined": ingest["quarantined"]},
        "duplicates": ingest["duplicates"],
        "projection_rejections": ingest["projection_rejections"],
        "facts_written": ingest["facts_written"],
        "not_hourly": ingest["not_hourly"],
        "keys": {"affected": affected, "dirty_retried": dirty_retried,
                 "recomputed": keys["recomputed"], "published": keys["published"],
                 "retry_stale": keys["retry_stale"], "pending": keys["pending"],
                 "failed": keys["failed"]},
        "dirty_backlog": backlog,
        "max_source_age_seconds": round(ingest["max_source_age_seconds"], 3),
        "max_processing_lag_seconds": round(max(lags), 3) if lags else None,
        "mean_processing_lag_seconds": round(sum(lags) / len(lags), 3) if lags else None,
        "offsets": offsets, "created_at": finished_at,
    }


def finalize_batch(
    db: Any, config: SpeedConfig, batch_id: int, *, ingest: Mapping[str, Any],
    keys: Mapping[str, Any], affected: int, dirty_retried: int,
    offsets: list[dict[str, Any]], started_at: datetime,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> dict[str, Any]:
    """Advance the frontier (every record is applied), write metrics, return the document."""
    from database import serving, speed

    products = set(product_topics(config.scope))
    serving.advance_frontier(
        db, scope=config.scope, run_id=config.run_id,
        offsets=[{"topic": o["topic"], "topic_epoch": config.epochs[o["topic"]],
                  "partition": o["partition"], "end_offset": o["last_offset"]}
                 for o in offsets if o["topic"] in products])
    document = batch_document(
        config, batch_id, ingest=ingest, keys=keys, affected=affected,
        dirty_retried=dirty_retried,
        backlog=speed.dirty_count(db, scope=config.scope, run_id=config.run_id),
        offsets=offsets, started_at=started_at, finished_at=clock())
    speed.record_batch(db, document)
    return document


def log_line(document: Mapping[str, Any]) -> str:
    """One JSON line per batch for ``kubectl logs`` (timestamps as ISO text)."""
    return json.dumps({"event": "speed_batch", **document}, sort_keys=True, default=_iso)


def _iso(value: Any) -> str:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    raise TypeError(type(value))


# --- Local driver (tests and small replays) ----------------------------------------


def summarize_offsets(records: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    spans: dict[tuple[str, int], list[int]] = {}
    for record in records:
        low, high = spans.setdefault((record["topic"], record["partition"]),
                                     [record["offset"], record["offset"]])
        spans[record["topic"], record["partition"]] = [min(low, record["offset"]),
                                                       max(high, record["offset"])]
    return [{"topic": t, "partition": p, "first_offset": low, "last_offset": high}
            for (t, p), (low, high) in sorted(spans.items())]


def run_batch(
    records: list[Mapping[str, Any]], config: SpeedConfig,
    repository_factory: Callable[[str, str], Any], batch_id: int, *,
    partitions: int = 1, project: bool = False,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> dict[str, Any]:
    """The whole micro-batch, sequentially. ``streaming.speed`` distributes these steps."""
    from database import speed

    started = clock()
    with repository_factory(config.mongo_uri, config.database) as repository:
        dirty = speed.dirty_refs(repository.db, scope=config.scope, run_id=config.run_id,
                                 limit=config.dirty_limit)
    chunks = [records[i::partitions] for i in range(partitions)]
    emitted = [row for chunk in chunks for row in ingest_partition(
        chunk, config, repository_factory, project=project, clock=clock)]
    ingest = merge_ingest(row[1] for row in emitted if row[0] == "metrics")
    keys = reduce_keys((row[1], row[2]) for row in emitted if row[0] == "key")
    affected = len(keys)
    for ref in dirty:
        keys.setdefault(key_tuple(ref), None)
    key_summary = merge_keys(recompute_partition(
        list(keys.items()), config, repository_factory, clock=clock))
    with repository_factory(config.mongo_uri, config.database) as repository:
        document = finalize_batch(
            repository.db, config, batch_id, ingest=ingest, keys=key_summary, affected=affected,
            dirty_retried=len(dirty), offsets=summarize_offsets(records), started_at=started,
            clock=clock)
    return document
