"""Performance experiments on a generated workload (P8.2).

    python -m bench.run pruning --root ROOT --workload 1m --output OUT
    python -m bench.run all     --root ROOT --workload 1m --output OUT

Each experiment writes ``OUT/<experiment>/metrics.json`` and one ``plan-<case>.txt`` per
case, taken from the plan Spark *executed* after the action ran (``formatted`` explain, or
the final adaptive plan). A hint or setting is a request; the report states what the plan
did, and several experiments record both. ``metrics.json`` holds cold/warm wall times,
rows, files/bytes/partitions the scans read (SQL metrics), shuffle read/write and spill
(status REST API, scoped by job group) and an environment block (Spark conf, executors,
commit, workload hash). A slower optimisation is a valid finding and is reported as is.

"Cold" means the first execution of a query shape in this application; it does not
clear the operating-system page cache. Use ``--reps`` of at least 3 to see variability.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import UTC, date, datetime, timedelta

from bench import DATASET
from bench import common as C
from bench import generate as G

SCHEMA_VERSION = 1
BASE_CONF = {
    "spark.sql.adaptive.enabled": True,
    "spark.sql.autoBroadcastJoinThreshold": 10 * 1024 * 1024,
    "spark.sql.adaptive.skewJoin.enabled": True,
    "spark.sql.parquet.filterPushdown": True,
    "spark.sql.optimizer.dynamicPartitionPruning.enabled": True,
}
HINT_STRATEGY = {
    "broadcast": "BroadcastHashJoin", "merge": "SortMergeJoin", "shuffle_hash": "ShuffledHashJoin",
}


def _F():
    from pyspark.sql import functions as F

    return F


def canon(rows, digits=4):
    """Order-independent, rounded form of result rows, to prove two plans agree."""
    def cell(v):
        return round(v, digits) if isinstance(v, float) else (str(v) if hasattr(v, "isoformat") else v)

    return sorted(tuple(cell(v) for v in row) for row in rows)


class Bench:
    def __init__(self, spark, *, root, workload, output, reps=3, params=None):
        self.spark, self.root, self.workload, self.output, self.reps = spark, root, workload, output, reps
        self.params = {**DEFAULTS, **(params or {})}
        self.base = G.workload_directory(root, workload)
        self.derived = C.join(self.base, "derived")
        self.manifest = G.load_manifest(spark, root, workload)
        if self.manifest.get("dataset") != DATASET:
            raise ValueError("not a benchmark workload")
        self.current = None

    def read(self, name):
        return self.spark.read.parquet(C.join(self.base, name))

    def read_derived(self, name):
        return self.spark.read.parquet(C.join(self.derived, name))

    def derived_table(self, name, build):
        """A derived copy owned by the benchmark, rebuilt when the workload changes."""
        path, marker = C.join(self.derived, name), C.join(self.derived, f"{name}.hash")
        current = self.manifest["workload_hash"]
        try:
            fresh = C.path_exists(self.spark, path) and C.read_text(self.spark, marker).strip() == current
        except Exception:
            fresh = False
        if not fresh:
            C.remove_tree(self.spark, path, inside=self.derived)
            with C.conf_scope(self.spark, **{"spark.sql.adaptive.enabled": False}):
                build().write.mode("overwrite").parquet(path)
            C.write_text(self.spark, marker, current + "\n")
        return self.spark.read.parquet(path)

    def case(self, name, build, *, conf=None, description="", reps=None):
        """Run one measured case under optional SQL conf; save its executed plan."""
        full = {**BASE_CONF, **(conf or {})}
        with C.conf_scope(self.spark, **full):
            record, rows = C.run_case(self.spark, f"{self.current}-{name}", build, reps=reps or self.reps)
        record.update(case=name, description=description, conf=_text_conf(conf or {}))
        plan = record.pop("plan")
        record["plan_file"] = f"plan-{name}.txt"
        header = (
            f"# {self.current} / {name}\n# {description}\n# conf: {record['conf']}\n"
            f"# workload {self.workload} {self.manifest['workload_hash'][:16]}\n\n"
        )
        C.write_text(self.spark, C.join(self.output, self.current, record["plan_file"]), header + plan)
        return record, rows


DEFAULTS = {
    "buckets": 16, "prune_days": None, "shuffle_partitions": (8, 32, 200),
    "aqe_shuffle_partitions": 200, "skew_hot_percent": 60,
    # 64 KiB threshold/advisory size triggers AQE skew splitting on both the 100k (~150-250 KiB
    # LZ4-compressed hot partition) and 1M (~2 MiB hot partition) workloads.
    "skew_threshold_bytes": 64 << 10,
    "skew_advisory_bytes": 64 << 10, "cache_rounds": 3,
}


def _text_conf(conf):
    return {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in conf.items()}


def check(assertions, name, ok, detail=""):
    assertions[name] = {"ok": bool(ok), "detail": detail}


def _by_name(cases):
    return {c["case"]: c for c in cases}


# --- Shared frames ----------------------------------------------------------------


def cleaned(b):
    """The reused 'cleaned frame': parse raw PM2.5 envelopes and keep the newest revision."""
    F = _F()
    raw = b.read("archive").where(F.col("topic") == G.TOPIC_PM25)
    parsed = raw.select(
        "date", F.from_json(F.col("value").cast("string"), G.PM25_SCHEMA).alias("e")
    ).select("date", "e.*")
    newest = parsed.groupBy("event_id").agg(
        F.max_by(F.struct("date", "station_id", "sensor_id", "period_start", "value"), "collected_at").alias("r")
    ).select("event_id", "r.*")
    return newest.where(F.col("value").between(0, 1000)).select(
        "event_id", "station_id", "sensor_id", F.col("period_start").alias("hour_start"), "value", "date"
    )


# --- Experiments -------------------------------------------------------------------


def pruning(b):
    F, spark = _F(), b.spark
    p = b.manifest["parameters"]
    first = date.fromisoformat(p["start_date"])
    window = b.params["prune_days"] or max(1, p["days"] // 10)
    lo = first + timedelta(days=max(0, (p["days"] - window) // 2))
    hi = lo + timedelta(days=window - 1)
    archive = b.read("archive")
    files = len(archive.inputFiles())
    flat = b.derived_table("archive-flat", lambda: b.read("archive").repartition(files))

    def query(frame):
        return (
            frame.where((F.col("date") >= F.lit(lo)) & (F.col("date") <= F.lit(hi)))
            .groupBy("topic").agg(F.count("*").alias("rows"), F.sum(F.length("value")).alias("value_bytes"))
        )

    note = f"date {lo}..{hi} ({window} of {p['days']} days)"
    cases = []
    rec, rows_p = b.case("partitioned-pruned", lambda: query(b.read("archive")),
                         description=f"partitionBy(date) data, {note}")
    cases.append(rec)
    rec, rows_f = b.case("unpartitioned-filter", lambda: query(flat),
                         description=f"same rows, same file count, no partitioning, {note}")
    cases.append(rec)
    rec, _ = b.case("partitioned-full-scan",
                    lambda: b.read("archive").groupBy("topic").agg(F.count("*"), F.sum(F.length("value"))),
                    description="no date filter: every partition is read")
    cases.append(rec)

    dates = b.derived_table("date_dim", lambda: spark.sql(
        f"SELECT d AS date, dayofweek(d) AS dow, weekofyear(d) AS week FROM "
        f"(SELECT explode(sequence(to_date('{p['start_date']}'), to_date('{p['end_date']}'), "
        f"interval 1 day)) AS d)").coalesce(1))
    target_dow = (first.isoweekday() % 7) + 1  # Spark dayofweek: Sunday = 1

    def dpp_query():
        fact = b.read("hourly")
        return (
            fact.join(dates.where(F.col("dow") == target_dow), "date")
            .groupBy("date").agg(F.count("*").alias("rows"), F.avg("value_ug_m3").alias("mean_ug_m3"))
        )

    on, rows_on = b.case("dpp-on", dpp_query, conf={"spark.sql.optimizer.dynamicPartitionPruning.enabled": True},
                         description="hourly (partitionBy date) JOIN date_dim WHERE dow=<first day's weekday>")
    off, rows_off = b.case("dpp-off", dpp_query, conf={"spark.sql.optimizer.dynamicPartitionPruning.enabled": False},
                           description="same query with dynamic partition pruning disabled")
    cases += [on, off]

    a, by = {}, _by_name(cases)
    part, flat_case, full = by["partitioned-pruned"], by["unpartitioned-filter"], by["partitioned-full-scan"]
    check(a, "partition_filters_in_plan", any("date" in f for f in part["plan_facts"]["partition_filters"]),
          str(part["plan_facts"]["partition_filters"]))
    check(a, "unpartitioned_has_no_partition_filters",
          not any(flat_case["plan_facts"]["partition_filters"]), str(flat_case["plan_facts"]["partition_filters"]))
    check(a, "pruned_reads_fewer_files",
          part["scan"]["files_read"] < flat_case["scan"]["files_read"] and part["scan"]["files_read"] < full["scan"]["files_read"],
          f"{part['scan']['files_read']} vs {flat_case['scan']['files_read']} (flat), {full['scan']['files_read']} (full)")
    check(a, "pruned_reads_fewer_bytes", part["scan"]["bytes_read"] < flat_case["scan"]["bytes_read"],
          f"{part['scan']['bytes_read']} vs {flat_case['scan']['bytes_read']}")
    check(a, "same_result", canon(rows_p) == canon(rows_f))
    check(a, "dpp_in_plan_when_enabled", on["plan_facts"]["dynamic_pruning"])
    check(a, "dpp_absent_when_disabled", not off["plan_facts"]["dynamic_pruning"])
    check(a, "dpp_reads_fewer_files", on["scan"]["files_read"] < off["scan"]["files_read"],
          f"{on['scan']['files_read']} vs {off['scan']['files_read']}")
    check(a, "dpp_same_result", canon(rows_on) == canon(rows_off))
    findings = [
        f"Filtering {note}: partitioned data read {part['scan']['files_read']} files / "
        f"{part['scan']['bytes_read']} bytes; the unpartitioned copy read {flat_case['scan']['files_read']} files / "
        f"{flat_case['scan']['bytes_read']} bytes (plan-partitioned-pruned.txt shows PartitionFilters).",
        f"Dynamic partition pruning: {'applied' if on['plan_facts']['dynamic_pruning'] else 'NOT applied'} when "
        f"enabled ({on['scan']['files_read']} files) vs {off['scan']['files_read']} files when disabled.",
    ]
    return {"cases": cases, "assertions": a, "findings": findings}


def bucketing(b):
    F, spark = _F(), b.spark
    n = b.params["buckets"]
    warehouse = spark.conf.get("spark.sql.warehouse.dir")
    tag = re.sub(r"\W", "_", b.workload)

    def save(frame, table, bucketed):
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        C.remove_tree(spark, C.join(warehouse, table), inside=warehouse)
        with C.conf_scope(spark, **{"spark.sql.adaptive.enabled": False}):
            shaped = frame.repartition(n, "station_id") if bucketed else frame.repartition(n)
            writer = shaped.write.format("parquet").mode("overwrite")
            if bucketed:
                writer = writer.bucketBy(n, "station_id").sortBy("station_id", "hour_start")
            writer.saveAsTable(table)

    tables = {}
    for source in ("hourly", "weather_hourly"):
        for bucketed in (True, False):
            name = f"bench_{tag}_{source}_{'bkt' if bucketed else 'plain'}"
            save(b.read(source).drop("date", "dataset", "run_id"), name, bucketed)
            tables[source, bucketed] = name

    def join_query(bucketed):
        left, right = spark.table(tables["hourly", bucketed]), spark.table(tables["weather_hourly", bucketed])
        return left.join(right, ["station_id", "hour_start"]).agg(
            F.count("*").alias("rows"), F.round(F.avg("value_ug_m3"), 4).alias("mean_pm25"),
            F.round(F.avg("temperature_2m"), 4).alias("mean_temp"))

    def group_query(bucketed):
        return spark.table(tables["hourly", bucketed]).groupBy("station_id").agg(
            F.round(F.avg("value_ug_m3"), 4).alias("mean_pm25"))

    # Plain sort-merge so that the plan, not a runtime switch, shows the Exchange difference.
    conf = {"spark.sql.adaptive.enabled": False, "spark.sql.autoBroadcastJoinThreshold": -1,
            "spark.sql.shuffle.partitions": n,
            # The tables are bucketed by station_id only, but the join also uses hour_start.
            # Spark 3.3+ requires co-partitioning on all join keys unless this is false.
            "spark.sql.requireAllClusterKeysForCoPartition": False}
    cases = []
    results = {}
    for label, bucketed in (("bucketed", True), ("plain", False)):
        rec, results[f"join-{label}"] = b.case(f"join-{label}", lambda bk=bucketed: join_query(bk), conf=conf,
                                               description=f"PM2.5 hourly JOIN weather hourly on (station_id, hour_start), {label} tables, {n} buckets")
        join_ops = C.subtree_operators(_plan_of(b, rec), root="SortMergeJoin")
        rec["below_join"] = dict(join_ops)
        cases.append(rec)
    for label, bucketed in (("bucketed", True), ("plain", False)):
        rec, results[f"group-{label}"] = b.case(f"groupby-{label}", lambda bk=bucketed: group_query(bk), conf=conf,
                                                description=f"GROUP BY station_id on {label} table")
        cases.append(rec)

    by = _by_name(cases)
    a = {}
    check(a, "bucketed_join_has_no_exchange_below_join", by["join-bucketed"]["below_join"].get("Exchange", 0) == 0,
          str(by["join-bucketed"]["below_join"]))
    check(a, "plain_join_exchanges_both_sides", by["join-plain"]["below_join"].get("Exchange", 0) == 2,
          str(by["join-plain"]["below_join"]))
    check(a, "bucketed_scan_in_plan", by["join-bucketed"]["plan_facts"]["bucketed_scan"])
    check(a, "bucketed_groupby_has_no_exchange_before_final_aggregate",
          by["groupby-bucketed"]["plan_facts"]["exchanges"] < by["groupby-plain"]["plan_facts"]["exchanges"],
          f"{by['groupby-bucketed']['plan_facts']['exchanges']} vs {by['groupby-plain']['plan_facts']['exchanges']}")
    check(a, "same_join_result", canon(results["join-bucketed"]) == canon(results["join-plain"]))
    findings = [
        "Tables are bucketed by station_id only; the join also uses hour_start, so the run sets "
        "spark.sql.requireAllClusterKeysForCoPartition=false (bucketing by both join keys would not need it).",
        f"Join on bucketed tables ({n} buckets by station_id, sorted): {by['join-bucketed']['below_join']} below the join, "
        f"warm median {_fmt(by['join-bucketed']['seconds_warm_median'])} s; plain tables: {by['join-plain']['below_join']}, "
        f"warm median {_fmt(by['join-plain']['seconds_warm_median'])} s.",
        "Bucketing moves the shuffle to write time; the table write is not included in these timings.",
    ]
    return {"cases": cases, "assertions": a, "findings": findings,
            "tables": {f"{s}:{'bucketed' if k else 'plain'}": t for (s, k), t in tables.items()}, "buckets": n}


def _plan_of(b, record):
    return C.read_text(b.spark, C.join(b.output, b.current, record["plan_file"]))


def _fmt(value):
    return "n/a" if value is None else f"{value:.2f}"


def caching(b):
    F, spark = _F(), b.spark
    from pyspark import StorageLevel

    levels = [("none", None), ("memory-only", StorageLevel.MEMORY_ONLY),
              ("memory-and-disk", StorageLevel.MEMORY_AND_DISK)]
    spark.catalog.clearCache()
    baseline = C.storage_info(spark)
    cases, a, answers = [], {}, {}
    check(a, "no_cached_data_before_start", not baseline, str(baseline))

    def actions(clean):
        return [
            ("station-hour-mean", clean.groupBy("station_id", "hour_start").agg(F.avg("value").alias("m"))),
            ("station-stats", clean.groupBy("station_id").agg(F.avg("value").alias("m"), F.max("value").alias("x"))),
            ("daily-quantile", clean.groupBy("date").agg(F.count("*").alias("n"),
                                                         F.percentile_approx("value", 0.9).alias("p90"))),
        ]

    for label, level in levels:
        clean = cleaned(b)
        if level is not None:
            clean.persist(level)
        group = f"bench-caching-{label}-{time.time_ns()}"
        rounds, last_frames = [], []
        storage_after_first = None
        try:
            spark.sparkContext.setJobGroup(group, f"caching-{label}")
            for index in range(b.params["cache_rounds"]):
                seconds = {}
                last_frames = actions(clean)
                for name, frame in last_frames:
                    started = time.perf_counter()
                    rows = frame.collect()
                    seconds[name] = time.perf_counter() - started
                    if index == 0 and name == "station-stats":
                        answers[label] = canon(rows)
                rounds.append(seconds)
                if index == 0:
                    storage_after_first = C.storage_info(spark)
            storage_end = C.storage_info(spark)
            plan = C.plan_text(last_frames[0][1])
            facts = C.plan_facts(plan)
            scans = C.scan_metrics(last_frames[0][1])
        finally:
            spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
            if level is not None:
                clean.unpersist(blocking=True)
        rec = {
            "case": label, "description": f"cleaned frame reused by 3 aggregations, {len(rounds)} rounds, persist={label}",
            "storage_level": None if level is None else str(level),
            "rounds_seconds": rounds, "seconds_cold": sum(rounds[0].values()),
            "seconds_warm": [sum(r.values()) for r in rounds[1:]],
            "seconds_warm_median": C._median([sum(r.values()) for r in rounds[1:]]) if len(rounds) > 1 else None,
            "storage_after_first_round": storage_after_first, "storage_at_end": storage_end,
            "stages_all_rounds": C.stage_metrics(spark, group), "scan": C.total_scan(scans),
            "plan_facts": facts, "plan_file": f"plan-{label}.txt",
            "storage_after_unpersist": C.storage_info(spark),
        }
        C.write_text(spark, C.join(b.output, b.current, rec["plan_file"]),
                     f"# caching / {label}: plan of the last 'station-hour-mean' action\n\n{plan}")
        cases.append(rec)

    by = _by_name(cases)
    for label in ("memory-only", "memory-and-disk"):
        c = by[label]
        check(a, f"{label}_registered_in_storage", bool(c["storage_at_end"]) and
              sum(i["memory_bytes"] + i["disk_bytes"] for i in c["storage_at_end"]) > 0, str(c["storage_at_end"]))
        check(a, f"{label}_released_after_unpersist", not c["storage_after_unpersist"], str(c["storage_after_unpersist"]))
        check(a, f"{label}_plan_reads_cache", c["plan_facts"]["in_memory_scan"])
    check(a, "uncached_plan_does_not_read_cache", not by["none"]["plan_facts"]["in_memory_scan"])
    check(a, "same_results", answers["none"] == answers["memory-only"] == answers["memory-and-disk"])
    findings = [
        f"{c['case']}: cold round {_fmt(c['seconds_cold'])} s, warm median {_fmt(c['seconds_warm_median'])} s, "
        f"cached memory {sum(i['memory_bytes'] for i in c['storage_at_end'])} B, disk {sum(i['disk_bytes'] for i in c['storage_at_end'])} B"
        for c in cases
    ]
    return {"cases": cases, "assertions": a, "findings": findings}


def plans(b):
    F, spark = _F(), b.spark
    cases, a, results = [], {}, {}
    hourly = lambda: b.read("hourly")  # noqa: E731
    stations = lambda: b.read("stations")  # noqa: E731

    # a) adaptive execution: coalescing of an over-partitioned shuffle
    wide = b.params["aqe_shuffle_partitions"]

    def aggregate():
        return cleaned(b).groupBy("station_id", "hour_start").agg(F.avg("value").alias("m"), F.count("*").alias("n"))

    for label, on in (("aqe-off", False), ("aqe-on", True)):
        rec, results[label] = b.case(label, aggregate, conf={
            "spark.sql.adaptive.enabled": on, "spark.sql.shuffle.partitions": wide},
            description=f"station-hour aggregate of the cleaned frame, shuffle.partitions={wide}")
        cases.append(rec)

    # b) skew join: one hot station
    hot = b.params["skew_hot_percent"]

    def skewed():
        fact = hourly().withColumn("station_id", F.when(
            F.pmod(F.xxhash64("station_id", "hour_start"), F.lit(100)) < hot, F.lit("openaq:1")
        ).otherwise(F.col("station_id")))
        return fact.join(stations().select("station_id", "country_code"), "station_id").groupBy("country_code").agg(
            F.count("*").alias("rows"), F.round(F.avg("value_ug_m3"), 4).alias("mean"))

    skew_conf = {"spark.sql.autoBroadcastJoinThreshold": -1, "spark.sql.shuffle.partitions": 8,
                 "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": b.params["skew_threshold_bytes"],
                 "spark.sql.adaptive.skewJoin.skewedPartitionFactor": 2,
                 "spark.sql.adaptive.advisoryPartitionSizeInBytes": b.params["skew_advisory_bytes"],
                 "spark.sql.adaptive.coalescePartitions.enabled": False}
    for label, aqe, skew in (("skew-aqe-off", False, False), ("skew-aqe-on-skewjoin-off", True, False),
                             ("skew-aqe-on-skewjoin-on", True, True)):
        rec, results[label] = b.case(label, skewed, conf={**skew_conf, "spark.sql.adaptive.enabled": aqe,
                                     "spark.sql.adaptive.skewJoin.enabled": skew},
                                     description=f"{hot}% of fact rows remapped to station openaq:1, sort-merge join with stations")
        cases.append(rec)

    # c) broadcast threshold: the planner's choice, not a hint
    def threshold_query():
        return hourly().join(stations().select("station_id", "country_code"), "station_id").groupBy("country_code").agg(
            F.round(F.avg("value_ug_m3"), 4).alias("mean"))

    for threshold in (-1, 1024, 10 << 20):
        rec, results[f"threshold-{threshold}"] = b.case(
            f"broadcast-threshold-{threshold}", threshold_query,
            conf={"spark.sql.adaptive.enabled": False, "spark.sql.autoBroadcastJoinThreshold": threshold},
            description=f"autoBroadcastJoinThreshold={threshold} bytes; stations dimension is {b.manifest['tables']['stations']['bytes']} bytes on disk")
        cases.append(rec)

    # d) Parquet pushdown and column pruning, on a copy clustered by station so that the
    # row-group statistics of each file cover a narrow station range
    clustered = b.derived_table("hourly-by-station", lambda: hourly().repartitionByRange(
        16, "station_id").sortWithinPartitions("station_id", "hour_start"))
    pushed_filter = (F.col("station_id") == "openaq:3") & (F.col("value_ug_m3") > 20)

    def narrow(on_filter=pushed_filter):
        return b.read_derived("hourly-by-station").where(on_filter).select("station_id", "hour_start", "value_ug_m3")

    for label, build, conf in (
        ("pushdown-on", narrow, {}),
        ("pushdown-off", narrow, {"spark.sql.parquet.filterPushdown": False}),
        ("opaque-filter", lambda: narrow((F.lower(F.col("station_id")) == "openaq:3") & (F.col("value_ug_m3") > 20)), {}),
        ("select-all-columns", lambda: b.read_derived("hourly-by-station").where(pushed_filter), {}),
    ):
        rec, results[label] = b.case(label, build, conf=conf, description="station_id = 'openaq:3' AND value_ug_m3 > 20 on hourly")
        cases.append(rec)

    by = _by_name(cases)
    check(a, "aqe_on_coalesces_shuffle_read", by["aqe-on"]["plan_facts"]["coalesced_shuffle_read"])
    check(a, "aqe_off_has_no_adaptive_plan", not by["aqe-off"]["plan_facts"]["adaptive_final"])
    tasks_on, tasks_off = (by[k]["stages_last_run"].get("numTasks") for k in ("aqe-on", "aqe-off"))
    check(a, "aqe_on_runs_fewer_tasks", tasks_on is None or tasks_off is None or tasks_on < tasks_off, f"{tasks_on} vs {tasks_off}")
    check(a, "aqe_same_result", canon(results["aqe-on"]) == canon(results["aqe-off"]))
    check(a, "skewjoin_applied_only_when_enabled",
          by["skew-aqe-on-skewjoin-on"]["plan_facts"]["skew_join"] and not by["skew-aqe-on-skewjoin-off"]["plan_facts"]["skew_join"],
          f"on={by['skew-aqe-on-skewjoin-on']['plan_facts']['skew_join']} off={by['skew-aqe-on-skewjoin-off']['plan_facts']['skew_join']}")
    check(a, "skew_same_result", canon(results["skew-aqe-off"]) == canon(results["skew-aqe-on-skewjoin-on"]))
    strategies = {t: by[f"broadcast-threshold-{t}"]["plan_facts"]["join_strategies"] for t in (-1, 1024, 10 << 20)}
    check(a, "threshold_changes_executed_strategy",
          strategies[-1] == ["SortMergeJoin"] and strategies[10 << 20] == ["BroadcastHashJoin"], str(strategies))
    pushed = by["pushdown-on"]["plan_facts"]["pushed_filters"]
    check(a, "filter_pushed_to_parquet", any("EqualTo(station_id" in f for f in pushed), str(pushed))
    # The plan lists PushedFilters even when parquet.filterPushdown is off (the planner
    # derives them before the reader decides), so the effect is judged by bytes read.
    read = {k: (by[k]["stages_last_run"].get("inputBytes"), by[k]["scan"]["output_rows"]) for k in ("pushdown-on", "pushdown-off")}
    check(a, "pushdown_reads_fewer_bytes_than_without",
          read["pushdown-on"][0] is None or read["pushdown-on"][0] < read["pushdown-off"][0], str(read))
    check(a, "opaque_expression_not_pushed", not any("EqualTo" in f for f in by["opaque-filter"]["plan_facts"]["pushed_filters"]),
          str(by["opaque-filter"]["plan_facts"]["pushed_filters"]))
    rs_narrow = by["pushdown-on"]["plan_facts"]["read_schema"]
    rs_all = by["select-all-columns"]["plan_facts"]["read_schema"]
    check(a, "column_pruning_in_read_schema",
          bool(rs_narrow) and bool(rs_all) and len(rs_narrow[0]) < len(rs_all[0]))
    check(a, "pushdown_same_result", canon(results["pushdown-on"]) == canon(results["pushdown-off"]) == canon(results["opaque-filter"]))
    findings = [
        f"AQE with {wide} shuffle partitions: {tasks_off} tasks off vs {tasks_on} tasks on; coalesced read in plan: "
        f"{by['aqe-on']['plan_facts']['coalesced_shuffle_read']}.",
        f"Skew join executed: {by['skew-aqe-on-skewjoin-on']['plan_facts']['skew_join']} (thresholds are size based; "
        "a hot key below the threshold is not split, and that is reported, not forced).",
        f"Executed strategy by broadcast threshold: {strategies}.",
        f"Parquet PushedFilters with pushdown on: {pushed}; with an expression wrapped around the column: "
        f"{by['opaque-filter']['plan_facts']['pushed_filters']}. The plan still lists PushedFilters with "
        f"parquet.filterPushdown=false; input bytes / scan rows, pushdown on vs off: {read}.",
    ]
    return {"cases": cases, "assertions": a, "findings": findings}


def joins(b):
    F, spark = _F(), b.spark
    cases, a, results = [], {}, {}
    conf = {"spark.sql.adaptive.enabled": False, "spark.sql.autoBroadcastJoinThreshold": -1,
            "spark.sql.shuffle.partitions": 16,
            "spark.sql.join.preferSortMergeJoin": True}

    def fact_dim(hint=None):
        stations = b.read("stations").select("station_id", "country_code")
        if hint:
            stations = stations.hint(hint)
        return b.read("hourly").join(stations, "station_id").groupBy("country_code").agg(
            F.count("*").alias("rows"), F.round(F.avg("value_ug_m3"), 4).alias("mean"))

    def fact_fact(hint=None):
        weather = b.read("weather_hourly").select("station_id", "hour_start", "temperature_2m")
        if hint:
            weather = weather.hint(hint)
        return b.read("hourly").join(weather, ["station_id", "hour_start"]).agg(
            F.count("*").alias("rows"), F.round(F.avg("value_ug_m3"), 4).alias("mean"))

    for shape, build, hints in (("fact-dim", fact_dim, ("broadcast", "merge", "shuffle_hash")),
                                ("fact-fact", fact_fact, ("merge", "shuffle_hash"))):
        for hint in hints:
            name = f"{shape}-{hint}"
            rec, results[name] = b.case(name, lambda h=hint, f=build: f(h), conf=conf,
                                        description=f"{shape} join, hint '{hint}' on the right side, AQE off")
            rec["requested"] = HINT_STRATEGY[hint]
            rec["executed"] = rec["plan_facts"]["join_strategies"]
            rec["hint_honored"] = rec["executed"] == [HINT_STRATEGY[hint]]
            cases.append(rec)
            check(a, f"{name}_executed_as_requested", rec["hint_honored"], f"requested {rec['requested']}, executed {rec['executed']}")
    rec, results["fact-dim-default"] = b.case("fact-dim-default-aqe", fact_dim, conf={"spark.sql.adaptive.enabled": True,
                                              "spark.sql.autoBroadcastJoinThreshold": 10 << 20},
                                              description="no hint, default threshold, AQE on: what the optimizer picks alone")
    rec["requested"], rec["executed"] = None, rec["plan_facts"]["join_strategies"]
    cases.append(rec)
    check(a, "fact_dim_same_result", len({str(canon(results[k])) for k in results if k.startswith("fact-dim")}) == 1)
    check(a, "fact_fact_same_result", canon(results["fact-fact-merge"]) == canon(results["fact-fact-shuffle_hash"]))
    findings = [
        f"{c['case']}: requested {c.get('requested')}, executed {c.get('executed')}, warm median {_fmt(c['seconds_warm_median'])} s, "
        f"shuffle write {c['stages_last_run'].get('shuffleWriteBytes')} B"
        for c in cases
    ]
    return {"cases": cases, "assertions": a, "findings": findings}


def shuffle_partitions(b):
    F, spark = _F(), b.spark
    cases, a, results = [], {}, {}

    def build():
        station_hour = cleaned(b).groupBy("station_id", "hour_start").agg(F.avg("value").alias("m"))
        return station_hour.groupBy("station_id").agg(F.round(F.avg("m"), 4).alias("mean"), F.count("*").alias("hours"))

    for count in b.params["shuffle_partitions"]:
        for aqe in (False, True):
            name = f"p{count}-aqe-{'on' if aqe else 'off'}"
            rec, results[name] = b.case(name, build, conf={"spark.sql.shuffle.partitions": count, "spark.sql.adaptive.enabled": aqe},
                                        description=f"spark.sql.shuffle.partitions={count}, AQE {'on' if aqe else 'off'}")
            rec["shuffle_partitions"] = count
            cases.append(rec)
    check(a, "same_result_for_every_setting", len({str(canon(r)) for r in results.values()}) == 1)
    off = [c for c in cases if c["case"].endswith("aqe-off")]
    tasks = {c["shuffle_partitions"]: c["stages_last_run"].get("numTasks") for c in off}
    check(a, "task_count_follows_setting_when_aqe_off",
          all(v is None for v in tasks.values()) or tasks[min(tasks)] < tasks[max(tasks)] or len(tasks) < 2, str(tasks))
    findings = [
        f"{c['case']}: warm median {_fmt(c['seconds_warm_median'])} s, tasks {c['stages_last_run'].get('numTasks')}, "
        f"shuffle write {c['stages_last_run'].get('shuffleWriteBytes')} B"
        for c in cases
    ]
    return {"cases": cases, "assertions": a, "findings": findings}


EXPERIMENTS = {
    "pruning": pruning, "bucketing": bucketing, "caching": caching, "plans": plans,
    "joins": joins, "shuffle-partitions": shuffle_partitions,
}


def run_experiment(b, name):
    b.current = name
    started = datetime.now(UTC)
    body = EXPERIMENTS[name](b)
    result = {
        "schema_version": SCHEMA_VERSION, "experiment": name, "dataset": DATASET,
        "workload": b.workload, "workload_hash": b.manifest["workload_hash"],
        "records": b.manifest["records"], "reps": b.reps,
        "params": {k: v for k, v in b.params.items()},
        "started_at": started.isoformat(), "finished_at": datetime.now(UTC).isoformat(),
        "environment": C.environment(b.spark, b.manifest), **body,
        "all_assertions_hold": all(v["ok"] for v in body["assertions"].values()),
    }
    C.write_json(b.spark, C.join(b.output, name, "metrics.json"), result)
    return result


def parser():
    a = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    a.add_argument("experiment", choices=[*EXPERIMENTS, "all"])
    a.add_argument("--root", required=True, help="archive root, hdfs://... or a local path")
    a.add_argument("--workload", required=True)
    a.add_argument("--output", required=True, help="results directory (hdfs://, file:// or local path)")
    a.add_argument("--reps", type=int, default=3, help="runs per case; the first is cold")
    a.add_argument("--buckets", type=int, default=DEFAULTS["buckets"])
    a.add_argument("--prune-days", type=int, help="days in the pruning query window (default 10%%)")
    a.add_argument("--shuffle-partitions", default="8,32,200")
    a.add_argument("--skew-hot-percent", type=int, default=DEFAULTS["skew_hot_percent"])
    a.add_argument("--skew-threshold-bytes", type=int, default=DEFAULTS["skew_threshold_bytes"])
    a.add_argument("--skew-advisory-bytes", type=int, default=DEFAULTS["skew_advisory_bytes"])
    a.add_argument("--cache-rounds", type=int, default=DEFAULTS["cache_rounds"])
    a.add_argument("--master", help="e.g. local[2]; on the cluster spark-defaults decides")
    return a


def main(argv=None, *, spark=None):
    """``spark`` lets a test pass its own session (with a warehouse); it is left running."""
    args = parser().parse_args(argv)
    if args.reps < 2:
        print("error: --reps must be at least 2 (one cold, one warm)", file=sys.stderr)
        return 2
    base = G.workload_directory(args.root, args.workload)
    owned = spark is None
    spark = spark or C.build_session(f"bench-{args.experiment}-{args.workload}", master=args.master,
                                     warehouse=C.join(base, "warehouse"))
    results = []
    try:
        b = Bench(spark, root=args.root, workload=args.workload, output=args.output, reps=args.reps,
                  params={"buckets": args.buckets, "prune_days": args.prune_days,
                          "shuffle_partitions": tuple(int(v) for v in args.shuffle_partitions.split(",")),
                          "skew_hot_percent": args.skew_hot_percent, "skew_threshold_bytes": args.skew_threshold_bytes,
                          "skew_advisory_bytes": args.skew_advisory_bytes, "cache_rounds": args.cache_rounds})
        names = list(EXPERIMENTS) if args.experiment == "all" else [args.experiment]
        failed = []
        for name in names:
            result = run_experiment(b, name)
            results.append(result)
            held = sum(v["ok"] for v in result["assertions"].values())
            print(f"[{name}] assertions {held}/{len(result['assertions'])} hold -> {C.join(args.output, name, 'metrics.json')}")
            failed += [f"{name}.{k}" for k, v in result["assertions"].items() if not v["ok"]]
            for line in result["findings"]:
                print("  -", line)
        from bench.report import render

        summary = render(results)
        C.write_text(spark, C.join(args.output, "summary.md"), summary)
        print(summary)
        if failed:
            print("assertions that did not hold (reported, not hidden): " + ", ".join(failed), file=sys.stderr)
        return 0
    finally:
        if owned:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
