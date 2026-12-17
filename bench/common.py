"""Spark session, filesystem, plan and metric helpers shared by the benchmark modules.

Paths may be local (``/tmp/x`` is rewritten to ``file:///tmp/x``) or ``hdfs://`` URLs, so
the same code runs in tests and on the cluster. Plan and metric helpers read what Spark
*executed* (formatted plan after an action, SQL metrics, stage metrics from the status
REST API) and never what a hint or setting asked for.
"""

from __future__ import annotations

import contextlib
import json
import os
import platform
import re
import subprocess
import sys
import time
import urllib.request
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse

SECRET_WORDS = ("secret", "password", "token", "credential", "key", "uri")

# --- Paths -------------------------------------------------------------------


def url(path: str) -> str:
    """Absolute URL for a Spark/Hadoop path; schemeless paths are local files."""
    path = str(path)
    if path.startswith("file:/") and not path.startswith("file://"):
        path = "file://" + path[len("file:"):]
    if re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", path):
        return path.rstrip("/") if len(path) > 8 else path
    return "file://" + str(Path(path).resolve())


def join(base: str, *parts: str) -> str:
    return "/".join([base.rstrip("/"), *[p.strip("/") for p in parts]])


def is_local(path: str) -> bool:
    return url(path).startswith("file://")


def _hadoop_path(spark, path):
    return spark._jvm.org.apache.hadoop.fs.Path(url(path))


def _fs(spark, path):
    return _hadoop_path(spark, path).getFileSystem(spark._jsc.hadoopConfiguration())


def path_exists(spark, path: str) -> bool:
    return _fs(spark, path).exists(_hadoop_path(spark, path))


def path_bytes(spark, path: str) -> int:
    """Total file bytes below a path (0 when absent)."""
    if not path_exists(spark, path):
        return 0
    return int(_fs(spark, path).getContentSummary(_hadoop_path(spark, path)).getLength())


def remove_tree(spark, path: str, *, inside: str) -> None:
    """Delete a directory this job owns; refuses anything outside ``inside``."""
    target, owner = url(path).rstrip("/"), url(inside).rstrip("/")
    if not target.startswith(owner + "/"):
        raise ValueError(f"refusing to delete {target}: not below {owner}")
    if path_exists(spark, target):
        _fs(spark, target).delete(_hadoop_path(spark, target), True)


def write_text(spark, path: str, text: str) -> None:
    """Write (overwrite) a small text file to a local path or an hdfs:// URL."""
    if is_local(path):
        target = Path(url(path)[len("file://"):])
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
        return
    fs, target = _fs(spark, path), _hadoop_path(spark, path)
    fs.mkdirs(target.getParent())
    stream = fs.create(target, True)
    try:
        stream.write(bytearray(text.encode("utf-8")))
    finally:
        stream.close()


def read_text(spark, path: str) -> str:
    if is_local(path):
        return Path(url(path)[len("file://"):]).read_text(encoding="utf-8")
    stream = _fs(spark, path).open(_hadoop_path(spark, path))
    try:
        return bytes(spark._jvm.org.apache.commons.io.IOUtils.toByteArray(stream)).decode("utf-8")
    finally:
        stream.close()


def write_json(spark, path: str, value) -> None:
    write_text(spark, path, json.dumps(value, indent=2, sort_keys=True, default=str) + "\n")


# --- Session -----------------------------------------------------------------


def build_session(app_name, *, master=None, warehouse=None, conf=None, local_tests=False):
    """One SparkSession. On the cluster the master comes from spark-defaults, not here."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    builder = builder.config("spark.sql.session.timeZone", "UTC")
    if warehouse:
        builder = builder.config("spark.sql.warehouse.dir", url(warehouse))
    if local_tests:
        builder = builder.config("spark.driver.memory", "1g").config("spark.ui.port", "4050")
    for key, value in (conf or {}).items():
        builder = builder.config(key, str(value))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


@contextlib.contextmanager
def conf_scope(spark, **settings):
    """Set SQL confs for a block and restore them after: ``conf_scope(spark, **{key: value})``."""
    previous = {key: spark.conf.get(key, None) for key in settings}
    try:
        for key, value in settings.items():
            spark.conf.set(key, str(value).lower() if isinstance(value, bool) else str(value))
        yield
    finally:
        for key, old in previous.items():
            if old is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, old)


# --- Plans -------------------------------------------------------------------


def plan_text(frame) -> str:
    """Formatted executed plan of a frame that has already run an action."""
    explain = frame.sparkSession._jvm.PythonSQLUtils.explainString
    return str(explain(frame._jdf.queryExecution(), "formatted"))


def tree_nodes(text: str) -> list[tuple[int, str]]:
    """(depth, operator name) of the physical plan tree.

    With adaptive execution only the final plan is read, never the initial one printed
    below it; the depth grows with nesting, so a node's subtree is the run of following
    nodes with a larger column.
    """
    nodes, inside = [], False
    for line in text.splitlines():
        if line.startswith("== Physical Plan =="):
            inside = True
            continue
        if not inside:
            continue
        if not line.strip() or "== Initial Plan ==" in line:
            if nodes or "== Initial Plan ==" in line:
                break
            continue
        body = line.lstrip(" :+|-")
        text_body = body.lstrip("*").strip()
        match = re.match(r"[A-Za-z]\w*", text_body)
        if text_body.startswith("==") or not match:
            continue
        nodes.append((len(line) - len(body), match.group(0)))
    return nodes


def operators(text: str) -> Counter:
    return Counter(name for _, name in tree_nodes(text))


def subtree_operators(text: str, *, root: str) -> Counter:
    """Operator names below the first plan node called ``root`` (e.g. ``SortMergeJoin``)."""
    nodes, names = tree_nodes(text), Counter()
    for index, (column, name) in enumerate(nodes):
        if name == root:
            for deeper, child in nodes[index + 1 :]:
                if deeper <= column:
                    break
                names[child] += 1
            break
    return names


def _bracket(text: str, label: str) -> list[str]:
    return [m.strip() for m in re.findall(rf"{label}: \[(.*?)\]\s*$", text, re.M)]


def plan_facts(text: str) -> dict:
    """What the executed plan did, as small searchable facts."""
    ops = operators(text)
    return {
        "operators": dict(ops),
        "exchanges": ops.get("Exchange", 0),
        "sorts": ops.get("Sort", 0),
        "join_strategies": sorted(
            name for name in ops
            if name in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin", "BroadcastNestedLoopJoin", "CartesianProduct")
        ),
        "partition_filters": _bracket(text, "PartitionFilters"),
        "pushed_filters": _bracket(text, "PushedFilters"),
        "read_schema": [m.strip() for m in re.findall(r"ReadSchema: (.*)$", text, re.M)],
        "dynamic_pruning": "dynamicpruning" in text,
        "adaptive_final": "isFinalPlan=true" in text,
        "coalesced_shuffle_read": "coalesced" in text,
        "skew_join": "skew=true" in text,
        "in_memory_scan": "InMemoryTableScan" in text,
        "bucketed_scan": "SelectedBucketsCount" in text,
    }


# --- SQL metrics of the executed scan ---------------------------------------


def _seq(seq):
    return [seq.apply(i) for i in range(seq.size())]


def _walk(node, seen, identity=id):
    """Physical plan nodes, looking through AQE query stages and reused exchanges."""
    if node is None:
        return
    key = identity(node)
    if key in seen:
        return
    seen.add(key)
    yield node
    name = node.getClass().getSimpleName()
    children = []
    if name == "AdaptiveSparkPlanExec":
        children = [node.executedPlan()]
    elif name.endswith("QueryStageExec"):
        children = [node.plan()]
    elif name == "ReusedExchangeExec":
        children = [node.child()]
    else:
        children = _seq(node.children())
    for child in children:
        yield from _walk(child, seen, identity)


def scan_metrics(frame) -> list[dict]:
    """File-scan metrics of an executed frame: files, bytes, partitions and rows read."""
    result = []
    try:
        plan = frame._jdf.queryExecution().executedPlan()
        identity = frame.sparkSession._jvm.java.lang.System.identityHashCode
        for node in _walk(plan, set(), identity):
            name = node.getClass().getSimpleName()
            if name not in ("FileSourceScanExec", "BatchScanExec"):
                continue
            values = {}
            iterator = node.metrics().iterator()
            while iterator.hasNext():
                pair = iterator.next()
                values[str(pair._1())] = int(pair._2().value())
            result.append(
                {
                    "node": name,
                    "files_read": values.get("numFiles"),
                    "bytes_read": values.get("filesSize"),
                    "partitions_read": values.get("numPartitions"),
                    "output_rows": values.get("numOutputRows"),
                    "metrics": values,
                }
            )
    except Exception as error:  # metrics are evidence, never a reason to fail a run
        return [{"error": f"{type(error).__name__}: {error}"[:300]}]
    return result


def total_scan(scans: list[dict]) -> dict:
    keys = ("files_read", "bytes_read", "partitions_read", "output_rows")
    return {k: sum(s.get(k) or 0 for s in scans if "error" not in s) for k in keys} | {
        "scans": len([s for s in scans if "error" not in s])
    }


# --- Stage metrics (status REST API) ----------------------------------------

STAGE_FIELDS = (
    "inputBytes", "inputRecords", "outputBytes", "shuffleReadBytes", "shuffleReadRecords",
    "shuffleWriteBytes", "shuffleWriteRecords", "memoryBytesSpilled", "diskBytesSpilled",
    "executorRunTime", "numTasks",
)


def _rest(spark, path):
    port = urlparse(spark.sparkContext.uiWebUrl or "").port
    if not port:
        raise RuntimeError("the Spark UI is disabled")
    base = f"http://127.0.0.1:{port}/api/v1/applications/{spark.sparkContext.applicationId}"
    with urllib.request.urlopen(base + path, timeout=10) as response:  # noqa: S310 - loopback
        return json.load(response)


def _drain_listeners(spark):
    try:
        spark.sparkContext._jsc.sc().listenerBus().waitUntilEmpty()
    except Exception:
        time.sleep(1.0)


def stage_metrics(spark, group: str) -> dict:
    """Sum stage metrics of every job started under one job group."""
    try:
        _drain_listeners(spark)
        jobs = [j for j in _rest(spark, "/jobs") if j.get("jobGroup") == group]
        wanted = {s for job in jobs for s in job.get("stageIds", [])}
        totals = dict.fromkeys(STAGE_FIELDS, 0)
        stages = 0
        for stage in _rest(spark, "/stages"):
            if stage["stageId"] in wanted and stage.get("status") in ("COMPLETE", "ACTIVE"):
                stages += 1
                for field in STAGE_FIELDS:
                    totals[field] += int(stage.get(field) or 0)
        return {"available": True, "jobs": len(jobs), "stages": stages, **totals}
    except Exception as error:
        return {"available": False, "reason": f"{type(error).__name__}: {error}"[:300]}


# --- Storage (cache) ----------------------------------------------------------


def storage_info(spark) -> list[dict]:
    """Cached RDDs with memory/disk use, from the live status store."""
    _drain_listeners(spark)
    infos = spark.sparkContext._jsc.sc().getRDDStorageInfo()
    return [
        {
            "name": str(info.name()).splitlines()[0][:80],
            "storage_level": str(info.storageLevel().description()),
            "partitions": int(info.numPartitions()),
            "cached_partitions": int(info.numCachedPartitions()),
            "memory_bytes": int(info.memSize()),
            "disk_bytes": int(info.diskSize()),
        }
        for info in infos
    ]


# --- Timed runs ---------------------------------------------------------------


def run_case(spark, name, build, *, reps=3, action=None):
    """Run ``build()`` (a fresh frame each time) ``reps`` times and keep the last run's evidence.

    Run 0 is "cold": first execution of this query shape in this application (file
    listing, code generation, JIT). Later runs are "warm". Neither clears the operating
    system page cache, so a cold figure is not a cold-disk figure.
    """
    action = action or (lambda frame: frame.collect())
    seconds, rows, frame, group = [], None, None, None
    for index in range(reps):
        frame = build()
        group = f"bench-{name}-{index}-{time.time_ns()}"
        spark.sparkContext.setJobGroup(group, name)
        started = time.perf_counter()
        rows = action(frame)
        seconds.append(time.perf_counter() - started)
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    text = plan_text(frame)
    scans = scan_metrics(frame)
    return {
        "name": name,
        "reps": reps,
        "seconds_cold": seconds[0],
        "seconds_warm": seconds[1:],
        "seconds_warm_median": _median(seconds[1:]) if seconds[1:] else None,
        "seconds_all": seconds,
        "result_rows": len(rows) if isinstance(rows, list) else None,
        "scan": total_scan(scans),
        "scan_nodes": scans,
        "stages_last_run": stage_metrics(spark, group),
        "plan": text,
        "plan_facts": plan_facts(text),
    }, rows


def _median(values):
    ordered = sorted(values)
    middle = len(ordered) // 2
    return ordered[middle] if len(ordered) % 2 else (ordered[middle - 1] + ordered[middle]) / 2


# --- Environment block ----------------------------------------------------------


def _git(args):
    try:
        out = subprocess.run(
            ["git", *args], capture_output=True, text=True, timeout=10,
            cwd=os.getenv("BENCH_SOURCE_DIR", os.getcwd()),
        )
        return out.stdout.strip() if out.returncode == 0 else None
    except (OSError, subprocess.SubprocessError):
        return None


def commit_info():
    commit = os.getenv("GIT_COMMIT") or _git(["rev-parse", "HEAD"]) or "unknown"
    dirty = os.getenv("GIT_DIRTY")
    if dirty is None:
        status = _git(["status", "--porcelain"])
        dirty = "unknown" if status is None else str(bool(status)).lower()
    return {"commit": commit, "dirty_tree": dirty}


def executors(spark) -> list[dict]:
    try:
        return [
            {
                "id": e["id"], "host": e.get("hostPort", "").split(":")[0],
                "cores": e.get("totalCores"), "max_memory_bytes": e.get("maxMemory"),
                "is_active": e.get("isActive"),
            }
            for e in _rest(spark, "/allexecutors")
        ]
    except Exception:
        count = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size()
        return [{"id": "unknown", "note": f"REST unavailable; {count} block managers"}]


def environment(spark, manifest=None, argv=None) -> dict:
    sc = spark.sparkContext
    conf = {
        key: value for key, value in sorted(sc.getConf().getAll())
        if key.startswith("spark.") and not any(w in key.lower() for w in SECRET_WORDS)
    }
    sql_conf = {
        key: spark.conf.get(key, None)
        for key in (
            "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled",
            "spark.sql.autoBroadcastJoinThreshold", "spark.sql.files.maxPartitionBytes",
            "spark.sql.parquet.filterPushdown", "spark.sql.optimizer.dynamicPartitionPruning.enabled",
            "spark.sql.sources.bucketing.enabled", "spark.sql.warehouse.dir",
        )
    }
    return {
        "utc_time": datetime.now(UTC).isoformat(),
        **commit_info(),
        "spark_version": spark.version,
        "python": platform.python_version(),
        "java": str(spark._jvm.System.getProperty("java.version")),
        "master": sc.master,
        "application_id": sc.applicationId,
        "default_parallelism": sc.defaultParallelism,
        "executors": executors(spark),
        "pod": os.getenv("POD_NAME"),
        "image": os.getenv("IMAGE_TAG", "urban-air-quality-spark-k8s:local"),
        "spark_conf": conf,
        "sql_conf_at_start": sql_conf,
        "workload": None if manifest is None else {
            k: manifest.get(k) for k in ("name", "workload_hash", "records", "dataset", "run_id", "seed")
        },
        "argv": list(argv if argv is not None else sys.argv),
    }
