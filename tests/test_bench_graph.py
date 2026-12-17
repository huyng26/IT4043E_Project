"""Station graph with GraphFrames (P9).

Needs pyspark, Java and the GraphFrames jar. The jar is added through ``spark.jars`` and
``addPyFile`` here; in the cluster image it is already on the classpath and PYTHONPATH.
Set ``GRAPHFRAMES_JAR`` to override the test image's location. Run in the Spark image::

    docker run --rm -v "$PWD":/src:ro -w /src -e PYTHONPATH=/src:/src/tests \
        urban-air-quality-spark-k8s:local python -m unittest tests.test_bench_graph -v
"""

import json
import math
import os
import random
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from bench import generate as G
from bench import graph as Gr
from bench import common as C

JAR = os.getenv(
    "GRAPHFRAMES_JAR", "/home/streaming/.ivy2/jars/graphframes_graphframes-0.8.3-spark3.5-s_2.12.jar"
)
try:
    import pyspark  # noqa: F401

    HAVE_SPARK = shutil.which("java") is not None and subprocess.run(
        ["java", "-version"], capture_output=True
    ).returncode == 0
except ImportError:
    HAVE_SPARK = False
SCHEMA = "station_id string, latitude double, longitude double, country_code string, locality string"


def offset(lat, lon, north_km, east_km):
    return lat + north_km / 111.32, lon + east_km / (111.32 * math.cos(math.radians(lat)))


def fixture():
    """Hub-and-spoke (s1..s4), a triangle (s5..s7) and a lone station (s8); threshold 10 km."""
    rows = []
    for name, (n, e) in {"s1": (0, 0), "s2": (8, 0), "s3": (0, 8), "s4": (-8, 0)}.items():
        rows.append((name, *offset(21.0, 105.8, n, e), "VN", "Hanoi"))  # leaves are 11.3 km apart
    for name, (n, e) in {"s5": (0, 0), "s6": (2, 0), "s7": (0, 2)}.items():
        rows.append((name, *offset(50.0, 19.9, n, e), "PL", "Krakow"))
    rows.append(("s8", -33.0, -70.0, "CL", "Santiago"))
    return rows


class PureTests(unittest.TestCase):
    def test_mongo_documents_become_station_rows(self):
        docs = [
            {"_id": "openaq:1", "geo": {"type": "Point", "coordinates": [105.8, 21.0]}, "country_code": "VN", "locality": "Hanoi"},
            {"_id": "openaq:2", "geo": None},
            {"_id": "openaq:3", "geo": {"coordinates": [1.0, 2.0]}, "is_mobile": True},
        ]
        self.assertEqual(
            Gr.station_rows(docs),
            [{"station_id": "openaq:1", "latitude": 21.0, "longitude": 105.8, "country_code": "VN", "locality": "Hanoi"}],
        )

    def test_grid_cells_are_never_narrower_than_the_threshold(self):
        for latitude in (0, 30, 60, 80):  # beyond 85 degrees the grid is not exact (documented)
            cell_lat, cell_lon, columns = Gr.grid_cells(25.0, latitude)
            self.assertGreaterEqual(cell_lat * Gr.KM_PER_DEGREE, 25.0 - 1e-9)
            for at in range(0, latitude + 1, 5):
                width = cell_lon * Gr.KM_PER_DEGREE * math.cos(math.radians(at))
                self.assertGreaterEqual(width, 25.0 - 1e-6, (latitude, at))
            self.assertAlmostEqual(columns * cell_lon, 360.0, places=9)

    def test_graph_version_depends_on_parameters_and_stations(self):
        a = Gr.graph_version({"max_km": 25}, {"h": 1})
        self.assertEqual(a, Gr.graph_version({"max_km": 25}, {"h": 1}))
        self.assertNotEqual(a, Gr.graph_version({"max_km": 10}, {"h": 1}))
        self.assertNotEqual(a, Gr.graph_version({"max_km": 25}, {"h": 2}))

    def test_iso_timestamp_parser_normalises_utc_and_rejects_garbage(self):
        z = Gr._parse_iso_utc("2026-01-01T00:00:00Z", "--train-start")
        order_fmt = Gr._parse_iso_utc("2026-01-01T00:00:00.000000+00:00", "--train-start")
        self.assertEqual(z, order_fmt)
        with self.assertRaises(Gr.GraphError):
            Gr._parse_iso_utc("not-a-timestamp", "--train-start")


@unittest.skipUnless(HAVE_SPARK and Path(JAR).exists(), "needs pyspark, Java and the GraphFrames jar")
class GraphTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="graph-test-")
        try:
            cls.spark = C.build_session(
                "graph-tests", master="local[2]", local_tests=True,
                conf={"spark.jars": JAR, "spark.sql.shuffle.partitions": "4", "spark.ui.enabled": "false"},
            )
        except Exception as error:
            shutil.rmtree(cls.tmp, ignore_errors=True)
            raise unittest.SkipTest(f"Spark does not start: {error}") from error
        cls.spark.sparkContext.addPyFile(JAR)
        cls.stations = cls.spark.createDataFrame(fixture(), SCHEMA)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def build(self, version, stations=None, **options):
        return Gr.build_graph(
            self.spark, self.stations if stations is None else stations, root=f"{self.tmp}/root",
            checkpoint_dir=f"{self.tmp}/ckpt/{version}", version=version, label="test", **{"max_km": 10.0, **options},
        )

    def results(self, version):
        rows = self.spark.read.parquet(f"{self.tmp}/root/graph/{version}/results").collect()
        return {r["station_id"]: r.asDict() for r in rows}

    def test_components_pagerank_and_triangles_of_a_hand_built_graph(self):
        summary = self.build("fixture")
        counts = summary["counts"]
        self.assertEqual(
            (counts["vertices"], counts["edges_undirected"], counts["components"], counts["largest_component"]),
            (8, 6, 3, 4),
        )
        self.assertEqual((counts["isolated_vertices"], counts["triangles"]), (1, 1))
        self.assertEqual(summary["component_sizes_top"], [4, 3, 1])
        results = self.results("fixture")
        self.assertEqual({results[s]["component_id"] for s in ("s1", "s2", "s3", "s4")}, {"s1"})  # stable: min station ID
        self.assertEqual({results[s]["component_id"] for s in ("s5", "s6", "s7")}, {"s5"})
        self.assertEqual(results["s8"]["component_id"], "s8")
        # The hub outranks its spokes, the triangle members sit between, the lone station is lowest.
        self.assertGreater(results["s1"]["pagerank"], results["s5"]["pagerank"])
        self.assertGreater(results["s5"]["pagerank"], results["s2"]["pagerank"])
        self.assertGreater(results["s2"]["pagerank"], results["s8"]["pagerank"])
        self.assertEqual([results[s]["triangle_count"] for s in ("s1", "s2", "s5", "s6", "s7", "s8")], [0, 0, 1, 1, 1, 0])
        self.assertEqual((results["s1"]["degree"], results["s2"]["degree"], results["s8"]["degree"]), (3, 1, 0))
        self.assertEqual(summary["top_pagerank"][0]["station_id"], "s1")
        self.assertIn("not pollution transport", summary["notice"])
        for part in ("stations", "edges", "results", "vertices"):
            self.assertTrue(self.spark.read.parquet(f"{self.tmp}/root/graph/fixture/{part}").count() >= 0)
        saved = json.loads(Path(f"{self.tmp}/root/graph/fixture/summary.json").read_text())
        self.assertEqual(saved["parameters"]["max_km"], 10.0)

    def test_a_threshold_that_removes_every_edge_is_a_valid_result(self):
        summary = self.build("no-edges", max_km=0.5)
        self.assertEqual((summary["counts"]["edges_undirected"], summary["counts"]["components"]), (0, 8))
        self.assertTrue(summary["algorithms"]["skipped"])
        self.assertEqual(self.results("no-edges")["s1"]["component_size"], 1)

    def test_empty_and_single_station_inputs(self):
        empty = self.build("empty", stations=self.spark.createDataFrame([], SCHEMA))
        self.assertEqual((empty["counts"]["vertices"], empty["counts"]["edges_undirected"], empty["counts"]["components"]), (0, 0, 0))
        one = self.build("one", stations=self.spark.createDataFrame(fixture()[:1], SCHEMA))
        self.assertEqual((one["counts"]["vertices"], one["counts"]["components"]), (1, 1))

    def test_invalid_and_duplicate_stations_are_dropped_and_counted(self):
        rows = fixture() + [("s1", 0.0, 0.0, None, None), ("bad", 95.0, 0.0, None, None), ("nan", float("nan"), 1.0, None, None)]
        summary = self.build("dirty", stations=self.spark.createDataFrame(rows, SCHEMA))
        self.assertEqual(summary["input"], {"station_rows": 11, "valid_unique_stations": 8, "dropped": 3})

    def test_grid_candidates_match_brute_force_including_the_antimeridian(self):
        rng = random.Random(3)
        rows = [(f"a{i}", rng.uniform(-60, 60), rng.uniform(-180, 180), None, None) for i in range(25)]
        rows += [(f"e{i}", rng.uniform(-3, 3) + 20, 179.5 + rng.uniform(-0.4, 0.4), None, None) for i in range(4)]
        rows += [(f"w{i}", rng.uniform(-3, 3) + 20, -179.5 + rng.uniform(-0.4, 0.4), None, None) for i in range(4)]
        threshold = 900.0

        def haversine(a, b):
            p1, p2 = math.radians(a[1]), math.radians(b[1])
            h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(b[2] - a[2]) / 2) ** 2
            return 2 * Gr.EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(h)))

        expected = {
            (a[0], b[0]) for i, a in enumerate(rows) for b in rows[i + 1:] if haversine(a, b) <= threshold
        }
        expected = {tuple(sorted(pair)) for pair in expected}
        frame = self.spark.createDataFrame(rows, SCHEMA)
        found = {(r["src"], r["dst"]) for r in Gr.distance_edges(frame, threshold).collect()}
        self.assertEqual(found, expected)
        self.assertTrue(any(s.startswith("e") and d.startswith("w") or s.startswith("w") and d.startswith("e") for s, d in expected))

    def test_correlation_weights_use_the_training_window_and_minimum_pairs(self):
        from pyspark.sql import Row

        def series(station, hours, values):
            return [Row(station_id=station, hour_start=f"2026-01-0{1 + h // 24}T{h % 24:02d}:00:00Z", value_ug_m3=float(v),
                        usable=True, date=f"2026-01-0{1 + h // 24}") for h, v in zip(hours, values)]

        base = [10 + (h * 7) % 13 for h in range(72)]
        rows = (
            series("s1", range(72), base) + series("s2", range(72), [v * 2 + 1 for v in base])
            + series("s3", range(72), [100 - v for v in base]) + series("s4", range(10), base[:10])
        )
        # Hours after the training window must not matter: s1 and s2 diverge wildly there.
        for h in range(5):
            for station, sign in (("s1", 1), ("s2", -1)):
                rows.append(Row(station_id=station, hour_start=f"2026-01-05T{h:02d}:00:00Z",
                                value_ug_m3=float(500 + 50 * h) if sign > 0 else -1.0 * (500 + 50 * h),
                                usable=True, date="2026-01-05"))
        path = f"{self.tmp}/pm25-hourly"
        self.spark.createDataFrame(rows).write.mode("overwrite").parquet(path)
        window = {"measurements": path, "train_start": "2026-01-01T00:00:00Z", "train_end": "2026-01-04T00:00:00Z", "min_pairs": 24}
        summary = self.build("weighted", **window)
        edges = {(r["src"], r["dst"]): r for r in self.spark.read.parquet(f"{self.tmp}/root/graph/weighted/edges").collect()}
        self.assertAlmostEqual(edges[("s1", "s2")]["correlation"], 1.0, places=6)
        self.assertAlmostEqual(edges[("s1", "s3")]["correlation"], -1.0, places=6)
        self.assertIsNone(edges[("s1", "s4")]["correlation"])  # 10 paired hours < 24
        self.assertEqual(edges[("s1", "s4")]["paired_hours"], 10)
        self.assertEqual(edges[("s1", "s2")]["paired_hours"], 72)
        self.assertEqual(summary["edge_stats"]["with_correlation"], 2 + 0)  # s1-s2, s1-s3 (s1-s4 is null)
        strong = self.build("strong", min_correlation=0.5, **window)
        self.assertEqual(strong["counts"]["edges_undirected"], 1)  # only s1-s2 survives; the triangle has no data
        self.assertEqual(strong["counts"]["components"], 7)

    def test_correlation_handles_batch_order_text_timestamps(self):
        from pyspark.sql import Row

        base = [10 + (h * 5) % 11 for h in range(48)]
        rows = []
        for h, v in enumerate(base):
            stamp = f"2026-01-0{1 + h // 24}T{h % 24:02d}:00:00.000000+00:00"
            day = f"2026-01-0{1 + h // 24}"
            rows.append(Row(station_id="s1", hour_start=stamp, value_ug_m3=float(v), usable=True, date=day))
            rows.append(Row(station_id="s2", hour_start=stamp, value_ug_m3=float(v * 3.0), usable=True, date=day))
        path = f"{self.tmp}/pm25-order-text"
        self.spark.createDataFrame(rows).write.mode("overwrite").partitionBy("date").parquet(path)
        summary = self.build(
            "order-text", measurements=path,
            train_start="2026-01-01T00:00:00Z", train_end="2026-01-03T00:00:00Z", min_pairs=48,
        )
        edges = {(r["src"], r["dst"]): r for r in self.spark.read.parquet(f"{self.tmp}/root/graph/order-text/edges").collect()}
        # All 48 hours (including 2026-01-01T00:00:00.000000+00:00) must match the Z-bounded window.
        self.assertEqual(edges[("s1", "s2")]["paired_hours"], 48)
        self.assertAlmostEqual(edges[("s1", "s2")]["correlation"], 1.0, places=6)
        self.assertEqual(summary["edge_stats"]["with_correlation"], 1)

    def test_a_training_window_is_required_with_measurements(self):
        with self.assertRaises(Gr.GraphError):
            self.build("bad-args", measurements="/nowhere")
        with self.assertRaises(Gr.GraphError):
            self.build("bad-args", min_correlation=0.5)
        with self.assertRaises(Gr.GraphError):
            self.build("bad-args", measurements="/nowhere",
                       train_start="2026-01-05T00:00:00Z", train_end="2026-01-01T00:00:00Z")

    def test_existing_graph_versions_are_not_overwritten(self):
        self.build("fixed")
        with self.assertRaisesRegex(Gr.GraphError, "overwrite"):
            self.build("fixed")
        self.assertEqual(self.build("fixed", overwrite=True)["counts"]["vertices"], 8)

    def test_station_graph_from_a_generated_workload(self):
        root = f"{self.tmp}/gen"
        G.generate(self.spark, root=root, workload="g", records=12_000, stations=24)
        base = f"{root}/bench/g"
        summary = Gr.build_graph(
            self.spark, self.spark.read.parquet(f"{base}/stations"), root=root, checkpoint_dir=f"{self.tmp}/ckpt/gen",
            measurements=f"{base}/hourly", train_start="2026-01-01T00:00:00Z", train_end="2026-01-08T00:00:00Z",
            max_km=60.0, min_pairs=24, label="benchmark", version="synthetic",
        )
        self.assertEqual(summary["label"], "benchmark")
        self.assertEqual(summary["counts"]["vertices"], 24)
        self.assertGreater(summary["counts"]["edges_undirected"], 0)
        self.assertGreater(summary["edge_stats"]["with_correlation"], 0)

    def test_cli_main_prints_the_summary(self):
        import contextlib
        import io

        path = f"{self.tmp}/stations.parquet"
        self.stations.write.mode("overwrite").parquet(path)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = Gr.main(["--root", f"{self.tmp}/root", "--stations", path, "--checkpoint-dir", f"{self.tmp}/ckpt/cli",
                            "--max-km", "10", "--graph-version", "cli"], spark=self.spark)
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out.getvalue())["counts"]["components"], 3)


if __name__ == "__main__":
    unittest.main()
