"""Let the live speed layer continue after a batch cutoff without replaying its backlog.

    python -m streaming.speed_skip --archive-root <root> --cutoff-file <cutoff.json>

Run it with the speed job stopped. The active batch generation must already cover the
cutoff: the batch then serves every skipped record, which is the Lambda split. Starting
the speed job at the cutoff alone would be wrong, because a later correction recomputes
its key (and the warnings of later hours) from *all* stored facts. So this job

1. reads the archived records between the speed frontier and the cutoff;
2. stores their facts and registers their keys in bulk, without computing any product;
3. clears changes a stopped micro-batch left pending: their facts are stored now;
4. advances the frontier to the cutoff, last, so an interrupted run is simply repeated.

It prints ``starting_offsets`` for ``streaming.speed --starting-offsets`` with a **new**
checkpoint. Skipped records do not reach the source projections (``measurements``,
``weather_vintages``, ``source_latest``) or ``stream_rejections``; start
``source_catalog`` at its old position, because the station list is built from it.
Do not roll back to a generation older than the cutoff afterwards.
"""

import argparse
import json
import os
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import UTC, datetime
from functools import partial
from typing import Any

from streaming.products import (
    LIVE_RUN_ID,
    decide_record,
    fact_from_decision,
    product_topics,
)
from streaming.speed_core import LIVE_TOPICS, SpeedConfig, _ref_of, fact_document

CHUNK = 1000
_DUPLICATE_KEY = 11000


class SkipError(RuntimeError):
    """The backlog cannot be skipped safely."""


def _bulk(collection: Any, operations: list[Any]) -> None:
    """Unordered upserts; repeats those that lost a race to create the same document."""
    from pymongo.errors import BulkWriteError

    for _ in range(5):
        if not operations:
            return
        try:
            collection.bulk_write(operations, ordered=False)
            return
        except BulkWriteError as error:
            failures = error.details.get("writeErrors", [])
            if (not failures or error.details.get("writeConcernErrors")
                    or any(f["code"] != _DUPLICATE_KEY for f in failures)):
                raise
            operations = [operations[f["index"]] for f in failures]
    raise SkipError("concurrent writers: is the speed job still running?")


def seed_partition(
    rows: Iterable[Any], config: SpeedConfig, repository_factory: Callable[[str, str], Any],
    *, clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> Iterator[dict[str, int]]:
    """Store the facts and register the keys of one partition; yields its counts."""
    from pymongo import UpdateOne

    from database.products import PRODUCT_SCHEMA_VERSION
    from database.serving import _dependency_id, _partition_field

    identity = {"scope": config.scope, "run_id": config.run_id}
    counts: Counter = Counter()
    facts: list[Any] = []
    keys: dict[str, tuple[dict[str, Any], dict[str, int]]] = {}

    def flush() -> None:
        _bulk(repository.db.key_dependencies, [
            UpdateOne(
                {"_id": _dependency_id(config.scope, config.run_id, key)},
                {"$inc": {"input_version": 1},
                 "$max": {f"offsets.{name}": offset for name, offset in offsets.items()},
                 "$setOnInsert": {"schema_version": PRODUCT_SCHEMA_VERSION, "pending": [],
                                  "dirty": False, **identity, **ref}},
                upsert=True)
            for key, (ref, offsets) in keys.items()])
        _bulk(repository.db.speed_facts, facts)
        counts["key_writes"] += len(keys)
        facts.clear()
        keys.clear()

    with repository_factory(config.mongo_uri, config.database) as repository:
        for row in rows:
            record = row.asDict() if hasattr(row, "asDict") else dict(row)
            counts["records"] += 1
            result = decide_record(
                record["topic"], record["value"], dataset=config.scope, run_id=config.run_id,
                rule_version=config.rule_version)
            if result["outcome"] != "decision":
                counts[result["outcome"]] += 1
                continue
            decision = result["decision"]
            counts[decision["disposition"]] += 1
            fact = fact_from_decision(decision)
            ref = _ref_of(fact)
            if ref is None:
                continue
            document = fact_document(config, decision, fact, ref,
                                     delivery_id=result["delivery_id"], record=record,
                                     seen_at=clock())
            facts.append(UpdateOne(
                {"_id": document["_id"]},
                {"$setOnInsert": {k: v for k, v in document.items() if k != "_id"}}, upsert=True))
            counts["facts"] += 1
            name = _partition_field(
                record["topic"], config.epochs[record["topic"]], record["partition"])
            offsets = keys.setdefault(ref["key"], (ref, {}))[1]
            offsets[name] = max(offsets.get(name, -1), record["offset"])
            if len(facts) >= CHUNK:
                flush()
        flush()
    yield dict(counts)


def skipped_ranges(database: Any, config: SpeedConfig, cutoff: Iterable[Mapping[str, Any]]
                   ) -> list[dict[str, Any]]:
    """Product-topic offsets after the speed frontier, up to and including the cutoff."""
    from database.serving import _frontier, _partition_field

    applied = _frontier(database, config.scope, config.run_id)
    ranges = []
    for item in cutoff:
        if item["topic"] not in product_topics(config.scope):
            continue
        if config.epochs.get(item["topic"]) != item["topic_epoch"]:
            raise SkipError(f"{item['topic']} has more than one topic epoch")
        done = applied.get(
            _partition_field(item["topic"], item["topic_epoch"], item["partition"]), -1)
        if done > item["end_offset"]:
            raise SkipError(f"speed is already past the cutoff of {item['topic']}")
        ranges.append({**item, "start_offset": max(item["start_offset"], done + 1)})
    return ranges


def check_batch_covers(database: Any, config: SpeedConfig, cutoff: Iterable[Mapping[str, Any]]
                       ) -> str:
    """The active generation that serves the skipped records, or an error."""
    from database.serving import _Context

    context = _Context(database, config.scope, config.run_id)
    held = {(c["topic"], c["topic_epoch"], c["partition"]): c["end_offset"]
            for c in context.manifest.get("cutoff", ())}
    if context.generation_id is None or context.rule != config.rule_version:
        raise SkipError(f"no active {config.rule_version} batch generation: run the batch first")
    for item in cutoff:
        if (item["topic"] in product_topics(config.scope) and item["end_offset"]
                > held.get((item["topic"], item["topic_epoch"], item["partition"]), -1)):
            raise SkipError(f"generation {context.generation_id} does not cover "
                            f"{item['topic']}/{item['partition']} up to {item['end_offset']}")
    return str(context.generation_id)


def finish(database: Any, config: SpeedConfig, ranges: Iterable[Mapping[str, Any]]) -> int:
    """Clear pending changes whose facts are now stored, then advance the frontier."""
    from pymongo import UpdateOne

    from database import serving

    ends = {(r["topic"], r["topic_epoch"], str(r["partition"])): r["end_offset"] for r in ranges}
    operations = []
    for document in database.key_dependencies.find(
            {"scope": config.scope, "run_id": config.run_id, "pending": {"$ne": []}}):
        for change in document["pending"]:
            topic, _, rest = change.partition("|")
            epoch, _, position = rest.rpartition("|")[0].rpartition("|")
            offset = change.rpartition("|")[2]
            if offset.isdigit() and int(offset) <= ends.get((topic, epoch, position), -1):
                operations.append(UpdateOne({"_id": document["_id"]}, {"$pull": {"pending": change}}))
    _bulk(database.key_dependencies, operations)
    serving.advance_frontier(database, scope=config.scope, run_id=config.run_id, offsets=ranges)
    return len(operations)


def starting_offsets(cutoff: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    """Kafka's ``startingOffsets`` JSON: the first offset after the cutoff."""
    result: dict[str, dict[str, int]] = {}
    for item in cutoff:
        result.setdefault(item["topic"], {})[str(item["partition"])] = item["end_offset"] + 1
    return result


def main(argv: list[str] | None = None) -> int:
    from database import MongoDB
    from database.products import check_product_database
    from streaming.archive import read_archive
    from streaming.batch_input import load_cutoff
    from streaming.speed import checkpoint_version, spark_session

    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--archive-root", required=True)
    parser.add_argument("--cutoff-file", required=True)
    parser.add_argument("--rule-version", default="rules-v2")
    parser.add_argument("--database", default=os.getenv("MONGO_DATABASE", "urban_air_quality"))
    parser.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"))
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER"))
    args = parser.parse_args(argv)
    document = load_cutoff(args.cutoff_file)
    if document["dataset"] != "live":
        raise ValueError("only the live scope has a backlog to skip")
    check_product_database(args.database, "live")
    cutoff = document["cutoff"]
    config = SpeedConfig(
        scope="live", run_id=LIVE_RUN_ID, rule_version=args.rule_version, topics=LIVE_TOPICS,
        epochs={c["topic"]: c["topic_epoch"] for c in cutoff}, query="speed-skip",
        checkpoint_version=checkpoint_version("live", ()), mongo_uri=args.mongo_uri,
        database=args.database)
    with MongoDB(args.mongo_uri, args.database) as repository:
        generation = check_batch_covers(repository.db, config, cutoff)
        ranges = skipped_ranges(repository.db, config, cutoff)
    wanted = [r for r in ranges if r["start_offset"] <= r["end_offset"]]
    expected = sum(r["end_offset"] - r["start_offset"] + 1 for r in wanted)
    counts: Counter = Counter()
    spark = spark_session("speed-skip", args.master)
    try:
        if wanted:
            topics = {r["topic"] for r in wanted}
            rows = read_archive(spark, args.archive_root, {
                "cutoff": wanted, "files": [f for f in document["files"] if f["topic"] in topics]})
            for part in (rows.select("topic", "partition", "offset", "value").rdd.mapPartitions(
                    partial(seed_partition, config=config, repository_factory=MongoDB)).collect()):
                counts.update(part)
        if counts["records"] != expected:
            raise SkipError(f"the archive returned {counts['records']} of {expected} records")
        with MongoDB(args.mongo_uri, args.database) as repository:
            cleared = finish(repository.db, config, ranges)
    finally:
        spark.stop()
    print(json.dumps({"event": "speed_skip", "generation_id": generation, "expected": expected,
                      "counts": dict(counts), "pending_cleared": cleared,
                      "starting_offsets": starting_offsets(cutoff)}, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
