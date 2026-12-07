"""Inspect, activate, roll back, compare and promote batch generations.

    python -m streaming.batch_admin status    --database D --scope experiment --run-id R
    python -m streaming.batch_admin activate  --database D --generation G [--expected G0]
    python -m streaming.batch_admin rollback  --database D --generation G0 --expected G
    python -m streaming.batch_admin promote   --database D --scope S --run-id R \\
        --rule-version rules-v2 --expected rules-v1
    python -m streaming.batch_admin compare   --base DIR --candidate DIR --output-path OUT

``compare`` reads two generations' Parquet (same scope/run, normally two rule
versions) and writes a side-by-side report. It needs no database and changes nothing
that is served. It also shows what the candidate decides about every delivery that
the base quarantined or could not process, so a rule upgrade is reviewed, then
promoted explicitly. Earlier generations and stored decisions are never rewritten.
"""

import argparse
import json
import os
from typing import Any

TOLERANCE = 1e-9


def compare_generations(
    spark: Any, base: str, candidate: str, *, output_path: str | None = None,
    start_date: str | None = None, end_date: str | None = None,
) -> dict[str, Any]:
    """Counts of changed station-hours and of re-decided deliveries.

    Dates are inclusive and prune Parquet partitions.
    """
    from pyspark.sql import functions as F

    from streaming.products import IDENTITY_FIELDS

    def table(root, name):
        frame = spark.read.parquet(f"{root.rstrip('/')}/{name}")
        if start_date:
            frame = frame.where(F.col("date") >= start_date)
        if end_date:
            frame = frame.where(F.col("date") <= end_date)
        return frame

    manifests = [json.loads(spark.read.text(f"{root.rstrip('/')}/manifest").first()["value"])
                 for root in (base, candidate)]
    for field in ("scope", "run_id", "manifest_id", "manifest_sha256"):
        if manifests[0][field] != manifests[1][field]:
            raise ValueError(f"generations have a different {field}; nothing to compare")

    a, b = F.col("a.value_ug_m3"), F.col("b.value_ug_m3")
    hours = (
        table(base, "pm25_hourly").alias("a").hint("merge")
        .join(table(candidate, "pm25_hourly").alias("b"), "key", "full")
        .select(
            "key", a.alias("base_value"), b.alias("candidate_value"),
            F.col("a.reason").alias("base_reason"), F.col("b.reason").alias("candidate_reason"),
            F.when(F.col("a.station_id").isNull(), "only_candidate")
            .when(F.col("b.station_id").isNull(), "only_base")
            .when(a.isNull() & b.isNull(), "unchanged")
            .when(a.isNull(), "gained_value").when(b.isNull(), "lost_value")
            .when(F.abs(a - b) <= TOLERANCE, "unchanged").otherwise("changed_value")
            .alias("change"),
        )
    )
    # Decisions are partitioned by event date, which a re-decided record may gain, so
    # both sides are read whole here.
    identity = list(IDENTITY_FIELDS)
    fields = ["outcome", "disposition", "quarantine_reason", "reason", "usable"]

    def decisions(root, prefix):
        return spark.read.parquet(f"{root.rstrip('/')}/decisions").select(
            *identity, *(F.col(f).alias(f"{prefix}_{f}") for f in fields))

    redecided = (
        decisions(base, "base")
        .where("base_disposition = 'quarantined' OR base_outcome IN ('rejected', 'not_processed')")
        .join(decisions(candidate, "candidate"), identity)
    )
    if output_path:
        hours.where("change <> 'unchanged'").write.mode("errorifexists").parquet(
            f"{output_path.rstrip('/')}/hour_changes")
        redecided.write.mode("errorifexists").parquet(f"{output_path.rstrip('/')}/redecided")

    def label(prefix):
        return F.coalesce(f"{prefix}_disposition", f"{prefix}_outcome")

    return {
        "base": {k: manifests[0][k] for k in ("generation_id", "rule_version")},
        "candidate": {k: manifests[1][k] for k in ("generation_id", "rule_version")},
        "station_hours": {r["change"]: r["count"] for r in hours.groupBy("change").count().collect()},
        "redecided": {
            f"{r['base']}->{r['candidate']}": r["count"]
            for r in redecided.groupBy(label("base").alias("base"),
                                       label("candidate").alias("candidate")).count().collect()
        },
    }


def status(database: Any, scope: str, run_id: str) -> dict[str, Any]:
    from database.products import promoted_rule

    query = {"scope": scope, "run_id": run_id}
    return {
        "promoted_rule": promoted_rule(database, scope, run_id),
        "active": {p["rule_version"]: p["generation_id"]
                   for p in database.active_generations.find(query)},
        "generations": [
            {k: g[k] for k in ("_id", "rule_version", "status", "attempts", "counts", "error")}
            for g in database.batch_generations.find(query).sort([("created_at", 1)])
        ],
    }


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Manage batch generations.")
    commands = result.add_subparsers(dest="command", required=True)
    for name in ("status", "activate", "rollback", "promote"):
        command = commands.add_parser(name)
        command.add_argument("--database", required=True)
        command.add_argument(
            "--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"))
        if name in ("status", "promote"):
            command.add_argument("--scope", required=True, choices=("live", "experiment"))
            command.add_argument("--run-id", required=True, help="'live' for the live scope")
        else:
            command.add_argument("--generation", required=True)
        if name == "promote":
            command.add_argument("--rule-version", required=True)
        if name != "status":
            command.add_argument("--expected", required=name != "activate",
                                 help="what must be active/promoted now")
    compare = commands.add_parser("compare")
    compare.add_argument("--base", required=True, help="base generation's Parquet directory")
    compare.add_argument("--candidate", required=True)
    compare.add_argument("--output-path", help="new directory for the detailed Parquet report")
    compare.add_argument("--start-date")
    compare.add_argument("--end-date")
    compare.add_argument("--master", default=os.getenv("SPARK_MASTER"))
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.command == "compare":
        from streaming.quality_batch import spark_session

        spark = spark_session("batch-compare", args.master)
        try:
            print(json.dumps(compare_generations(
                spark, args.base, args.candidate, output_path=args.output_path,
                start_date=args.start_date, end_date=args.end_date), indent=2, sort_keys=True))
        finally:
            spark.stop()
        return 0

    from database import MongoDB
    from database import products as store

    with MongoDB(args.mongo_uri, args.database) as repository:
        db = repository.db
        if args.command == "status":
            print(json.dumps(status(db, args.scope, args.run_id), indent=2))
        elif args.command == "activate":
            store.activate_generation(db, args.generation, expected=args.expected)
        elif args.command == "rollback":
            store.rollback_generation(db, args.generation, expected=args.expected)
        else:
            store.promote_rule(
                db, args.scope, args.run_id, args.rule_version, expected=args.expected)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
