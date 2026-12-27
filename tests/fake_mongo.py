"""Just enough in-memory MongoDB for the product tests, with unique ``_id`` and indexes.

Set TEST_MONGO_URI to run the same tests against a real, disposable server instead:
each test then uses a random database and drops it. Never point it at real data.
"""

import copy
import os
import uuid
from types import SimpleNamespace

from pymongo.errors import BulkWriteError, DuplicateKeyError

MISSING = object()


def test_database(prefix="p5test"):
    """Return ``(database, cleanup)``."""
    name = f"{prefix}_{uuid.uuid4().hex[:12]}"
    uri = os.getenv("TEST_MONGO_URI")
    if not uri:
        return FakeDatabase(name), lambda: None
    from pymongo import MongoClient

    client = MongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=3000)

    def cleanup():
        client.drop_database(name)
        client.close()

    return client[name], cleanup


test_database.__test__ = False


def _get(document, path):
    for part in path.split("."):
        if not isinstance(document, dict) or part not in document:
            return MISSING
        document = document[part]
    return document


def _set(document, path, value):
    *parents, last = path.split(".")
    for part in parents:
        document = document.setdefault(part, {})
    document[last] = value


def _equal(value, expected):
    if value is MISSING:
        return expected is None
    return value == expected or (isinstance(value, list) and expected in value)


def _matches(document, query):
    for path, condition in query.items():
        if path == "$or":
            if not any(_matches(document, q) for q in condition):
                return False
            continue
        value = _get(document, path)
        if not (isinstance(condition, dict) and any(k.startswith("$") for k in condition)):
            if not _equal(value, condition):
                return False
            continue
        for operator, operand in condition.items():
            if operator == "$ne":
                ok = not _equal(value, operand)
            elif operator == "$in":
                ok = any(_equal(value, o) for o in operand)
            elif value is MISSING or value is None:
                ok = False
            else:
                ok = {"$gt": lambda: value > operand, "$gte": lambda: value >= operand,
                      "$lt": lambda: value < operand, "$lte": lambda: value <= operand}[operator]()
            if not ok:
                return False
    return True


def _apply(document, update, inserting):
    for operator, fields in update.items():
        for path, operand in fields.items():
            value = _get(document, path)
            if operator == "$set" or (operator == "$setOnInsert" and inserting):
                _set(document, path, copy.deepcopy(operand))
            elif operator == "$inc":
                _set(document, path, (0 if value is MISSING else value) + operand)
            elif operator == "$max":
                _set(document, path, operand if value is MISSING else max(value, operand))
            elif operator == "$addToSet":
                items = [] if value is MISSING else value
                _set(document, path, items if operand in items else [*items, operand])
            elif operator == "$pull":
                if value is not MISSING:
                    _set(document, path, [v for v in value if v != operand])
            elif operator != "$setOnInsert":
                raise NotImplementedError(operator)


class FakeCursor:
    def __init__(self, documents):
        self.documents = documents

    def sort(self, keys, direction=1):
        if isinstance(keys, str):  # pymongo's sort("field", direction) form
            keys = [(keys, direction)]
        for field, direction in reversed(keys):
            self.documents.sort(key=lambda d: _get(d, field), reverse=direction < 0)
        return self

    def limit(self, count):
        self.documents = self.documents[:count]
        return self

    def __iter__(self):
        return iter(self.documents)


class FakeCollection:
    def __init__(self):
        self.documents = {}
        self.unique = []

    def create_index(self, keys, unique=False, **_):
        if unique:
            self.unique.append([k for k, _ in keys])

    def _check_unique(self, document):
        for fields in self.unique:
            key = [_get(document, f) for f in fields]
            for other in self.documents.values():
                if other["_id"] != document["_id"] and [_get(other, f) for f in fields] == key:
                    raise DuplicateKeyError("duplicate index key")

    def insert_one(self, document):
        if document["_id"] in self.documents:
            raise DuplicateKeyError("duplicate _id")
        self._check_unique(document)
        self.documents[document["_id"]] = copy.deepcopy(document)

    def find(self, query=None, projection=None):
        found = [d for d in self.documents.values() if _matches(d, query or {})]
        if projection:
            found = [{k: d[k] for k in ("_id", *projection) if k in d} for d in found]
        return FakeCursor(copy.deepcopy(found))

    def find_one(self, query=None, projection=None, sort=None):
        cursor = self.find(query, projection)
        return next(iter(cursor.sort(sort) if sort else cursor), None)

    def distinct(self, field, query=None):
        found = (_get(d, field) for d in self.find(query).documents)
        return sorted({v for v in found if v is not MISSING}, key=repr)

    def count_documents(self, query):
        return len(list(self.find(query)))

    def update_one(self, query, update, upsert=False):
        for identity, document in self.documents.items():
            if _matches(document, query):
                _apply(document, update, inserting=False)
                return SimpleNamespace(matched_count=1)
        if upsert:
            document = {k: v for k, v in query.items() if not isinstance(v, dict)}
            _apply(document, update, inserting=True)
            self.insert_one(document)
        return SimpleNamespace(matched_count=0)

    def find_one_and_update(self, query, update, return_document=None, upsert=False):
        held = self.find_one(query)
        self.update_one(query, update, upsert=upsert)
        return held and self.find_one({"_id": held["_id"]})

    def bulk_write(self, operations, ordered=True):
        errors = []
        for index, op in enumerate(operations):
            try:
                self.update_one(op._filter, op._doc, upsert=op._upsert)
            except DuplicateKeyError as error:
                errors.append({"index": index, "code": 11000, "errmsg": str(error)})
                if ordered:
                    break
        if errors:
            raise BulkWriteError({"writeErrors": errors, "writeConcernErrors": []})


class FakeDatabase:
    def __init__(self, name="fake"):
        self.name = name
        self.collections = {}

    def __getitem__(self, name):
        return self.collections.setdefault(name, FakeCollection())

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return self[name]

    def list_collection_names(self):
        return [n for n, c in self.collections.items() if c.documents]

    def create_collection(self, name, **_):
        self[name]

    def command(self, *_, **__):
        return {"ok": 1}
