"""Shared helpers of the speed-layer tests: Kafka-style rows, fake repository, references."""

import fcntl
import os
import pickle
from datetime import UTC, datetime

from batch_support import EPOCH, cutoff_ranges

from models import digest
from streaming.products import build_products
from streaming.quality.contracts_v2 import EXPERIMENT_TOPICS
from streaming.speed_core import SpeedConfig

RULE = "rules-v2"
CLOCK = datetime(2026, 1, 3, 1, 31, tzinfo=UTC)


def source(records):
    """Kafka-source rows (what Spark hands to ``foreachBatch``) of archive-style records."""
    return [
        {"topic": r["topic"], "partition": r["partition"], "offset": r["offset"],
         "timestamp": r["kafka_timestamp"], "key": None, "value": r["value"]}
        for r in records
    ]


def live_config(**options):
    options.setdefault("topics", ("air_quality_raw", "weather_raw"))
    return SpeedConfig(
        scope="live", run_id="live", rule_version=options.pop("rule_version", RULE),
        epochs={"air_quality_raw": EPOCH, "weather_raw": EPOCH}, query="speed-live",
        checkpoint_version="v2", **options)


def experiment_config(run_id="run-1", **options):
    return SpeedConfig(
        scope="experiment", run_id=run_id, rule_version=options.pop("rule_version", RULE),
        topics=options.pop("topics", EXPERIMENT_TOPICS),
        epochs={topic: EPOCH for topic in EXPERIMENT_TOPICS}, query=f"speed-{run_id}",
        checkpoint_version="v1", database="experiment_test", **options)


class FakeRepository:
    """The slice of ``database.MongoDB`` the speed layer uses, over a fake database."""

    def __init__(self, db):
        self.db = db

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def save_quality_decision(self, document):
        from database.speed import insert_once

        return insert_once(self.db.quality_decisions, document)[0]

    def save_quality_receipt(self, document):
        from database.speed import insert_once

        return insert_once(self.db.quality_receipts, document)[0]

    def record_quality_rejection(self, document):
        from database.speed import insert_once

        return insert_once(self.db.quality_rejections, document)[0]

    def record_stream_rejection(self, record, error):
        from database.speed import insert_once

        identity = digest([record["topic"], record["partition"], record["offset"]])
        return insert_once(self.db.stream_rejections, {
            "_id": identity, "topic": record["topic"], "partition": record["partition"],
            "offset": record["offset"], "error": error})[0]

    def complete_stream_batch(self, query_name, batch_id, offsets):
        self.db.control.update_one(
            {"_id": "stream:" + query_name},
            {"$set": {"batch_id": batch_id, "offsets": offsets}}, upsert=True)

    def complete_quality_batch(self, query_name, batch_id, offsets, counts):
        self.db.control.update_one(
            {"_id": "stream:" + query_name},
            {"$set": {"batch_id": batch_id, "offsets": offsets, "counts": counts}}, upsert=True)

    def __getattr__(self, name):
        # Live strict projections (save_measurement, ...) are not under test here.
        if name.startswith("save_"):
            return lambda *args, **kwargs: None
        raise AttributeError(name)


def factory(db):
    return lambda uri, database: FakeRepository(db)


def speed_products(db, scope="live", run_id="live", rule=RULE):
    """Published speed products by key, as the resolver would read them."""
    return {
        d["key"]: d["speed"][rule]["product"]
        for d in db.key_dependencies.find({"scope": scope, "run_id": run_id})
        if rule in d.get("speed", {})
    }


def reference(records, *, dataset="live", run_id="live", rule=RULE):
    """The plain-Python batch reference of the same input, keyed like the speed products."""
    products = build_products(
        records, cutoff_ranges(records), dataset=dataset, run_id=run_id, rule_version=rule)
    return {p["key"]: p for p in [*products["pm25"], *products["weather"]]}


def assert_close(case, actual, expected, path=""):
    """Equality with a tolerance on floats (the same sums in another order)."""
    if isinstance(expected, dict):
        case.assertEqual(set(actual), set(expected), path)
        for key in expected:
            assert_close(case, actual[key], expected[key], f"{path}.{key}")
    elif isinstance(expected, list):
        case.assertEqual(len(actual), len(expected), path)
        for i, (a, e) in enumerate(zip(actual, expected)):
            assert_close(case, a, e, f"{path}[{i}]")
    elif isinstance(expected, float):
        case.assertAlmostEqual(actual, expected, 9, path)
    else:
        case.assertEqual(actual, expected, path)


# --- A fake database that Spark's Python worker processes can share ----------------


class SharedCollection:
    """Every operation locks the state file, applies it to a ``FakeCollection``, saves."""

    def __init__(self, path, name):
        self._path, self._name = path, name

    def __getattr__(self, method):
        if method.startswith("_"):
            raise AttributeError(method)

        def run(*args, **kwargs):
            return _transaction(self._path, self._name, method, args, kwargs)

        return run


def _transaction(path, name, method, args, kwargs):
    from fake_mongo import FakeCollection
    from pymongo.errors import PyMongoError

    with open(path + ".lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = {"collections": {}, "fault": None}
        if os.path.exists(path):
            with open(path, "rb") as handle:
                state = pickle.load(handle)
        fault = state["fault"]
        if fault and fault["collection"] == name and fault["method"] == method:
            fault["seen"] += 1
            if fault["seen"] == fault["after"]:
                state["fault"] = None
                _save(path, state)
                raise PyMongoError(f"injected failure of {name}.{method}")
        collection = state["collections"].setdefault(name, FakeCollection())
        result = getattr(collection, method)(*args, **kwargs)
        _save(path, state)
        return result


def _save(path, state):
    with open(path + ".tmp", "wb") as handle:
        pickle.dump(state, handle)
    os.replace(path + ".tmp", path)


class SharedDatabase:
    """Same interface as ``fake_mongo.FakeDatabase``, visible to every process."""

    def __init__(self, path, name="shared_test"):
        self.path, self.name = path, name

    def __getitem__(self, name):
        return SharedCollection(self.path, name)

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return self[name]

    def list_collection_names(self):
        if not os.path.exists(self.path):
            return []
        with open(self.path, "rb") as handle:
            return [n for n, c in pickle.load(handle)["collections"].items() if c.documents]

    def create_collection(self, name, **_):
        return None

    def command(self, *_, **__):
        return {"ok": 1}

    def inject_fault(self, collection, method, after):
        """Fail the ``after``-th call of ``collection.method`` once (any process)."""
        self[collection].count_documents({})  # make sure the file exists
        with open(self.path + ".lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with open(self.path, "rb") as handle:
                state = pickle.load(handle)
            state["fault"] = {"collection": collection, "method": method, "after": after,
                              "seen": 0}
            _save(self.path, state)


class SharedRepositoryFactory:
    """Picklable ``repository_factory``: executors open the same shared database."""

    def __init__(self, path):
        self.path = path

    def __call__(self, uri, database):
        return FakeRepository(SharedDatabase(self.path))
