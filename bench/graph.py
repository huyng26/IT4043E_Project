"""Station graph with GraphFrames (P9, optional extension).

    python -m bench.graph --root ROOT --stations mongo|PATH --checkpoint-dir DIR \\
        [--measurements PM25_HOURLY_PATH --train-start 2026-01-01 --train-end 2026-01-15]

Vertices are stations (id, coordinates, country, locality). Edges join stations closer than
``--max-km`` (great-circle distance). Candidate pairs come from a lat/lon grid: each station
is joined only with the 3x3 neighbouring cells, so there is no full cross join. With
``--measurements`` an edge also carries the Pearson correlation of the two stations' hourly
PM2.5 over a *training* window (usable hours only, both present, at least ``--min-pairs``
paired hours, otherwise null); ``--min-correlation`` can then drop weak edges. Compute the
window before any forecast origin you evaluate: edges built on later data leak the future.

Algorithms: connected components, PageRank and triangle count. Results are written to
``ROOT/graph/<graph_version>/{stations,edges,results,vertices}`` (Parquet) and ``summary.json``.
An empty or tiny graph is a valid result.

**What this is not.** An edge says two stations are near each other, and optionally that
their PM2.5 moved together in the training window. That is not pollution transport:
correlated stations may share weather, traffic cycles or sensor behaviour, and a missing
edge does not mean no transport. PageRank here is unweighted (GraphFrames 0.8 ignores edge
weights) and measures position in the proximity/correlation network only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
import time
from datetime import UTC, datetime

from bench import common as C

SCHEMA_VERSION = 1
EARTH_RADIUS_KM = 6371.0088
KM_PER_DEGREE = 111.32
NOTICE = (
    "Edges mean proximity (and optionally correlated PM2.5 in a training window). "
    "Correlation is not pollution transport."
)


class GraphError(Exception):
    pass


def _F():
    from pyspark.sql import functions as F

    return F


# --- Inputs ----------------------------------------------------------------------


def station_rows(documents):
    """Station catalog documents (Mongo ``stations`` shape) to plain rows; skips unusable ones."""
    rows = []
    for doc in documents:
        geo = doc.get("geo") or {}
        coordinates = geo.get("coordinates")
        if not coordinates or doc.get("is_mobile") is True:
            continue
        rows.append(
            {
                "station_id": doc["_id"], "latitude": float(coordinates[1]), "longitude": float(coordinates[0]),
                "country_code": doc.get("country_code"), "locality": doc.get("locality"),
            }
        )
    return rows


def read_mongo_stations(spark, uri, database):
    """The stations collection through the read-only user; stations are few, so driver-side."""
    from pymongo import MongoClient

    client = MongoClient(uri, serverSelectionTimeoutMS=15000)
    try:
        docs = list(client[database].stations.find(
            {"geo": {"$ne": None}}, {"geo": 1, "country_code": 1, "locality": 1, "is_mobile": 1}))
    finally:
        client.close()
    schema = "station_id string, latitude double, longitude double, country_code string, locality string"
    return spark.createDataFrame(station_rows(docs), schema)


def read_stations(spark, source):
    if source == "mongo":
        uri = os.getenv("MONGO_URI")
        if not uri:
            raise GraphError("--stations mongo needs MONGO_URI (from the mongo-app or mongo-reader secret)")
        return read_mongo_stations(spark, uri, os.getenv("MONGO_DATABASE", "urban_air_quality"))
    path = C.url(source)
    frame = spark.read.json(path) if source.endswith((".json", ".jsonl")) else spark.read.parquet(path)
    missing = {"station_id", "latitude", "longitude"} - set(frame.columns)
    if missing:
        raise GraphError(f"stations input lacks columns: {sorted(missing)}")
    return frame


def clean_stations(frame):
    """Valid, de-duplicated vertices plus counts of what was dropped and why."""
    F = _F()
    for column in ("country_code", "locality"):
        if column not in frame.columns:
            frame = frame.withColumn(column, F.lit(None).cast("string"))
    frame = frame.select(
        F.col("station_id").cast("string"), F.col("latitude").cast("double"),
        F.col("longitude").cast("double"), "country_code", "locality")
    valid = (
        F.col("station_id").isNotNull() & F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180)
        & ~F.isnan("latitude") & ~F.isnan("longitude")
    )
    kept = frame.where(valid).dropDuplicates(["station_id"])
    return kept, frame, valid


# --- Edges -----------------------------------------------------------------------


def haversine_km(lat1, lon1, lat2, lon2):
    F = _F()
    dlat, dlon = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return 2 * EARTH_RADIUS_KM * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def grid_cells(max_km, max_abs_latitude):
    """Cell sizes in degrees so that every cell is at least ``max_km`` wide everywhere.

    ``columns`` divides 360 degrees evenly (using ``floor``) so there is no narrow remainder
    cell at +-180 degrees that could separate antimeridian neighbours across two cells.
    """
    cell_lat = max_km / KM_PER_DEGREE
    cos = max(math.cos(math.radians(min(max_abs_latitude, 85.0))), 0.087)
    min_cell_lon = min(360.0, max_km / (KM_PER_DEGREE * cos))
    columns = max(1, math.floor(360.0 / min_cell_lon))
    cell_lon = 360.0 / columns
    return cell_lat, cell_lon, columns


def distance_edges(stations, max_km):
    """Station pairs (src < dst) within ``max_km``, found through neighbouring grid cells."""
    F = _F()
    top = stations.agg(F.max(F.abs("latitude"))).first()[0]
    if top is None:
        return stations.sparkSession.createDataFrame([], "src string, dst string, distance_km double")
    cell_lat, cell_lon, columns = grid_cells(max_km, top)
    cells = stations.select(
        "station_id", "latitude", "longitude",
        F.floor((F.col("latitude") + 90) / cell_lat).cast("long").alias("ci"),
        F.pmod(F.floor((F.col("longitude") + 180) / cell_lon), F.lit(columns)).cast("long").alias("cj"),
    )
    neighbours = F.array(*[
        F.struct((F.col("ci") + di).alias("ci"), F.pmod(F.col("cj") + dj, F.lit(columns)).alias("cj"))
        for di in (-1, 0, 1) for dj in (-1, 0, 1)
    ])
    left = cells.select(
        F.col("station_id").alias("src"), F.col("latitude").alias("lat1"), F.col("longitude").alias("lon1"),
        F.explode(neighbours).alias("cell"))
    right = cells.select(
        F.col("station_id").alias("dst"), F.col("latitude").alias("lat2"), F.col("longitude").alias("lon2"),
        F.col("ci").alias("cell_i"), F.col("cj").alias("cell_j"))
    pairs = left.join(right, (F.col("cell.ci") == F.col("cell_i")) & (F.col("cell.cj") == F.col("cell_j"))
                      & (F.col("src") < F.col("dst")))
    return (
        pairs.select("src", "dst", haversine_km(F.col("lat1"), F.col("lon1"), F.col("lat2"), F.col("lon2")).alias("distance_km"))
        .where(F.col("distance_km") <= max_km).dropDuplicates(["src", "dst"])
    )


def _parse_iso_utc(text: str, name: str) -> datetime:
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as error:
        raise GraphError(f"invalid ISO timestamp for {name}: {text!r}") from error
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def correlation_edges(edges, measurements, *, train_start, train_end, min_pairs):
    """Add ``correlation`` (null unless enough paired usable hours) and ``paired_hours``."""
    F = _F()
    start_dt = _parse_iso_utc(train_start, "--train-start")
    end_dt = _parse_iso_utc(train_end, "--train-end")
    if not start_dt < end_dt:
        raise GraphError("--train-start must be earlier than --train-end")
    start_iso, end_iso = start_dt.isoformat(), end_dt.isoformat()
    # Parse hour_start as UTC timestamp so both "Z" (synthetic) and ".000000+00:00" (batch
    # product order_text) compare accurately against any ISO-8601 window bounds.
    hour_ts = F.to_timestamp(F.col("hour_start"))
    m = measurements.where(
        F.col("usable") & F.col("value_ug_m3").isNotNull()
        & (hour_ts >= F.to_timestamp(F.lit(start_iso)))
        & (hour_ts < F.to_timestamp(F.lit(end_iso)))
    )
    if "date" in measurements.columns:  # partition pruning on the date partition column
        start_day, end_day = start_dt.date().isoformat(), end_dt.date().isoformat()
        if measurements.schema["date"].dataType.simpleString() == "date":
            m = m.where(
                (F.col("date") >= F.lit(start_day).cast("date"))
                & (F.col("date") <= F.lit(end_day).cast("date"))
            )
        else:
            m = m.where((F.col("date") >= F.lit(start_day)) & (F.col("date") <= F.lit(end_day)))
    m = m.select("station_id", "hour_start", "value_ug_m3")
    a, b = m.alias("a"), m.alias("b")
    paired = (
        edges.join(a, F.col("src") == F.col("a.station_id"))
        .join(b, (F.col("dst") == F.col("b.station_id")) & (F.col("a.hour_start") == F.col("b.hour_start")))
        .groupBy("src", "dst")
        .agg(F.count("*").alias("paired_hours"), F.corr(F.col("a.value_ug_m3"), F.col("b.value_ug_m3")).alias("r"))
    )
    out = edges.join(paired, ["src", "dst"], "left")
    return out.select(
        "src", "dst", "distance_km", F.coalesce("paired_hours", F.lit(0)).cast("long").alias("paired_hours"),
        F.when(F.col("paired_hours") >= min_pairs, F.col("r")).cast("double").alias("correlation"))


# --- Algorithms --------------------------------------------------------------------


def _import_graphframes():
    try:
        from graphframes import GraphFrame
    except ImportError as error:
        raise GraphError("graphframes is not importable: the image must carry the jar on the classpath "
                         "and PYTHONPATH (tests add spark.jars and sc.addPyFile)") from error
    return GraphFrame


def analyse(spark, vertices, edges, *, checkpoint_dir, pagerank_iterations=10, reset=0.15, to_unpersist=None):
    """Run the three algorithms; returns the per-station result frame and timings."""
    F = _F()
    from pyspark.sql import Window

    GraphFrame = _import_graphframes()
    timings, skipped = {}, []
    ids = vertices.select(F.col("station_id").alias("id"))
    symmetric = edges.select("src", "dst").union(edges.select(F.col("dst").alias("src"), F.col("src").alias("dst")))
    n_vertices, n_edges = ids.count(), edges.count()
    base = ids.select("id")
    if n_vertices == 0:
        empty = spark.createDataFrame([], "station_id string, component_id string, component_size long, degree long, pagerank double, triangle_count long")
        return empty, {"skipped": ["no vertices"], "seconds": {}}
    if n_edges == 0:
        skipped.append("no edges: every station is its own component; PageRank is the reset share; no triangles")
        result = base.select(
            F.col("id").alias("station_id"), F.col("id").alias("component_id"), F.lit(1).cast("long").alias("component_size"),
            F.lit(0).cast("long").alias("degree"), F.lit(reset).alias("pagerank"), F.lit(0).cast("long").alias("triangle_count"))
        return result, {"skipped": skipped, "seconds": {}}
    graph = GraphFrame(ids, symmetric)
    spark.sparkContext.setCheckpointDir(C.url(checkpoint_dir))
    started = time.perf_counter()
    components = graph.connectedComponents().select("id", "component")
    components.cache().count()
    timings["connected_components"] = time.perf_counter() - started
    started = time.perf_counter()
    ranks = graph.pageRank(resetProbability=reset, maxIter=pagerank_iterations).vertices.select("id", "pagerank")
    ranks.cache().count()
    timings["pagerank"] = time.perf_counter() - started
    started = time.perf_counter()
    triangles = graph.triangleCount().select("id", F.col("count").alias("triangle_count"))
    triangles.cache().count()
    timings["triangle_count"] = time.perf_counter() - started
    if to_unpersist is not None:
        to_unpersist.extend((components, ranks, triangles))
    degrees = symmetric.groupBy("src").agg(F.count("*").alias("degree")).withColumnRenamed("src", "id")
    named = components.withColumn("component_id", F.min("id").over(Window.partitionBy("component")))  # stable name
    result = (
        named.join(ranks, "id").join(triangles, "id").join(degrees, "id", "left")
        .withColumn("component_size", F.count("*").over(Window.partitionBy("component_id")))
        .select(F.col("id").alias("station_id"), "component_id", F.col("component_size").cast("long"),
                F.coalesce("degree", F.lit(0)).cast("long").alias("degree"), "pagerank",
                F.col("triangle_count").cast("long"))
    )
    return result, {"skipped": skipped, "seconds": timings}


# --- Orchestration -----------------------------------------------------------------


def graph_version(parameters, stations_fingerprint):
    blob = json.dumps({"parameters": parameters, "stations": stations_fingerprint}, sort_keys=True, default=str)
    return "g-" + hashlib.sha256(blob.encode()).hexdigest()[:10]


def build_graph(spark, stations_frame, *, root, checkpoint_dir, measurements=None, train_start=None,
                train_end=None, max_km=25.0, min_pairs=48, min_correlation=None, pagerank_iterations=10,
                label="live", version=None, overwrite=False):
    F = _F()
    if max_km <= 0:
        raise GraphError("--max-km must be positive")
    if measurements is not None:
        if not (train_start and train_end):
            raise GraphError("--measurements needs --train-start and --train-end (the training window)")
        if not _parse_iso_utc(train_start, "--train-start") < _parse_iso_utc(train_end, "--train-end"):
            raise GraphError("--train-start must be earlier than --train-end")
    if min_correlation is not None and measurements is None:
        raise GraphError("--min-correlation needs --measurements")
    vertices, raw, valid = clean_stations(stations_frame)
    n_input = raw.count()
    # Inputs and results go through Parquet and are read back: GraphFrames iterates with
    # checkpoints, and cached frames with a long lineage made its plans explode.
    fingerprint = vertices.agg(F.sum(F.xxhash64("station_id", "latitude", "longitude")).alias("h"), F.count("*").alias("n")).first().asDict()
    n_valid = vertices.count()
    parameters = {
        "max_km": max_km, "min_pairs": min_pairs, "min_correlation": min_correlation,
        "train_start": train_start, "train_end": train_end, "measurements": measurements,
        "pagerank_iterations": pagerank_iterations, "label": label,
    }
    version = version or graph_version(parameters, fingerprint)
    out = C.join(root, "graph", version)
    summary_path = C.join(out, "summary.json")
    if C.path_exists(spark, summary_path) and not overwrite:
        raise GraphError(f"{summary_path} exists; pass --overwrite or choose another --graph-version")
    started = datetime.now(UTC)
    vertices.write.mode("overwrite").parquet(C.join(out, "stations"))
    vertices = spark.read.parquet(C.join(out, "stations"))
    edges = distance_edges(vertices, max_km)
    if measurements is not None:
        edges = correlation_edges(edges, spark.read.parquet(C.url(measurements)), train_start=train_start,
                                  train_end=train_end, min_pairs=min_pairs)
        if min_correlation is not None:
            edges = edges.where(F.col("correlation") >= min_correlation)
    else:
        edges = edges.select("src", "dst", "distance_km", F.lit(None).cast("long").alias("paired_hours"),
                             F.lit(None).cast("double").alias("correlation"))
    edges.write.mode("overwrite").parquet(C.join(out, "edges"))
    edges = spark.read.parquet(C.join(out, "edges"))
    to_unpersist = []
    try:
        results, info = analyse(spark, vertices, edges, checkpoint_dir=checkpoint_dir,
                                pagerank_iterations=pagerank_iterations, to_unpersist=to_unpersist)
        results.write.mode("overwrite").parquet(C.join(out, "results"))
    finally:
        for frame in to_unpersist:
            frame.unpersist()
    results = spark.read.parquet(C.join(out, "results"))
    vertices.join(results, "station_id", "left").write.mode("overwrite").parquet(C.join(out, "vertices"))
    vertex_table = spark.read.parquet(C.join(out, "vertices"))

    n_edges = edges.count()
    top = [
        {"station_id": r["station_id"], "pagerank": r["pagerank"], "degree": r["degree"], "component_id": r["component_id"],
         "country_code": r["country_code"], "locality": r["locality"]}
        for r in vertex_table.orderBy(F.desc("pagerank"), "station_id").limit(10).collect()
    ] if n_valid else []
    sizes = sorted(
        (r["n"] for r in results.groupBy("component_id").agg(F.count("*").alias("n")).collect()), reverse=True)
    stats = edges.agg(F.count("correlation").alias("n"), F.min("correlation").alias("min"),
                      F.avg("correlation").alias("mean"), F.max("correlation").alias("max"),
                      F.avg("distance_km").alias("mean_km")).first().asDict()
    triangle_total = results.agg(F.sum("triangle_count")).first()[0] or 0
    summary = {
        "schema_version": SCHEMA_VERSION, "graph_version": version, "label": label,
        "notice": NOTICE, "parameters": parameters,
        "input": {"station_rows": n_input, "valid_unique_stations": n_valid, "dropped": n_input - n_valid},
        "counts": {"vertices": n_valid, "edges_undirected": n_edges, "isolated_vertices": sum(1 for s in sizes if s == 1),
                   "components": len(sizes), "largest_component": sizes[0] if sizes else 0,
                   "triangles": int(triangle_total) // 3},
        "component_sizes_top": sizes[:20],
        "edge_stats": {"with_correlation": stats["n"], "correlation_min": stats["min"], "correlation_mean": stats["mean"],
                       "correlation_max": stats["max"], "mean_distance_km": stats["mean_km"]},
        "top_pagerank": top, "algorithms": {"seconds": info["seconds"], "skipped": info["skipped"],
                                            "pagerank_weighted": False},
        "stations_fingerprint": fingerprint, "output": out,
        "started_at": started.isoformat(), "finished_at": datetime.now(UTC).isoformat(),
        "environment": {"spark_version": spark.version, **C.commit_info()},
    }
    C.write_json(spark, summary_path, summary)
    return summary


def _blank_none(value):
    """Kubernetes ConfigMap parameters are strings; an empty one means "not set"."""
    return value or None


def _blank_float(value):
    return float(value) if value else None


def parser():
    a = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    a.add_argument("--root", required=True, help="archive root; output goes to <root>/graph/<version>/")
    a.add_argument("--stations", required=True, help="'mongo' or a Parquet/JSON path with station_id, latitude, longitude, ...")
    a.add_argument("--checkpoint-dir", required=True, help="Spark checkpoint dir for connectedComponents (HDFS on the cluster)")
    a.add_argument("--measurements", type=_blank_none, help="Parquet of station-hour PM2.5 (station_id, hour_start, value_ug_m3, usable)")
    a.add_argument("--train-start", type=_blank_none, help="inclusive ISO hour_start, e.g. 2026-01-01T00:00:00Z")
    a.add_argument("--train-end", type=_blank_none, help="exclusive ISO hour_start of the training window")
    a.add_argument("--max-km", type=float, default=25.0)
    a.add_argument("--min-pairs", type=int, default=48, help="paired usable hours needed for a correlation")
    a.add_argument("--min-correlation", type=_blank_float, help="drop edges below this correlation (needs --measurements)")
    a.add_argument("--pagerank-iterations", type=int, default=10)
    a.add_argument("--label", default="live", help="data label stored in the summary (benchmark for synthetic runs)")
    a.add_argument("--graph-version", type=_blank_none, help="default: hash of the parameters and stations")
    a.add_argument("--overwrite", action="store_true")
    a.add_argument("--master", help="e.g. local[2]; on the cluster spark-defaults decides")
    return a


def main(argv=None, *, spark=None):
    """``spark`` lets a test pass its own session; it is then left running."""
    args = parser().parse_args(argv)
    owned = spark is None
    spark = spark or C.build_session("station-graph", master=args.master)
    try:
        run_id = f"{args.graph_version or 'run'}-{int(time.time())}"
        summary = build_graph(
            spark, read_stations(spark, args.stations), root=args.root,
            checkpoint_dir=C.join(args.checkpoint_dir, run_id), measurements=args.measurements,
            train_start=args.train_start, train_end=args.train_end, max_km=args.max_km,
            min_pairs=args.min_pairs, min_correlation=args.min_correlation,
            pagerank_iterations=args.pagerank_iterations, label=args.label, version=args.graph_version,
            overwrite=args.overwrite)
        print(json.dumps({k: summary[k] for k in ("graph_version", "label", "counts", "top_pagerank", "output")}, indent=2))
        return 0
    except GraphError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    finally:
        if owned:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
