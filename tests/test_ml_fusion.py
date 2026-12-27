"""Spark per-city fusion matches the Python reference (database.fusion.fuse_hours).

Spark test; skipped without PySpark (run it in the Spark test container).
"""

import unittest
from datetime import UTC, datetime, timedelta

try:
    from database.fusion import fuse_hours
    from pyspark.sql import SparkSession

    from ml import features
    from ml_support import PM25_SCHEMA, MODEL
    from streaming.batch_input import BatchContext
except ImportError as error:
    raise unittest.SkipTest(f"the ml extra is not installed: {error}") from error

spark = None
START = datetime(2026, 1, 1, tzinfo=UTC)


def setUpModule():
    global spark
    try:
        spark = (SparkSession.builder.master("local[2]").appName("ml-fusion-tests")
                 .config("spark.driver.memory", "1g").config("spark.sql.shuffle.partitions", "4")
                 .config("spark.ui.enabled", "false").getOrCreate())
    except Exception as error:  # noqa: BLE001
        raise unittest.SkipTest(f"Spark does not start: {error}") from error
    spark.sparkContext.setLogLevel("ERROR")
    features.configure(spark)


def tearDownModule():
    if spark is not None:
        spark.stop()


def text(n):
    return (START + timedelta(hours=n)).isoformat().replace("+00:00", "Z")


def row(station, n, value):
    usable = value is not None
    return {"key": f"pm25|{station}|{text(n)}", "station_id": station, "hour_start": text(n),
            "value_ug_m3": value, "usable": usable, "reason": None if usable else "no_observation",
            "coverage": None, "coverage_reason": None, "observation_count": 1,
            "usable_count": int(usable), "quality_flags": [], "warnings": [], "date": text(n)[:10]}


class FusionSparkTests(unittest.TestCase):
    def test_spark_fusion_equals_python_reference(self):
        rows = [row("openaq:7", 0, 30.0), row("waqi:1", 0, 28.0), row("open-meteo-aq:x", 0, 20.0),
                row("openaq:7", 1, None), row("waqi:1", 1, 27.0), row("open-meteo-aq:x", 1, 21.0),
                row("open-meteo-aq:x", 2, 22.0), row("unmapped:9", 2, 99.0)]
        context = BatchContext(mappings={"schema_version": 1, "mappings": [
            {"station_id": s, "location_id": "open-meteo:x", "model": MODEL}
            for s in ("openaq:7", "waqi:1", "open-meteo-aq:x")]})
        fused = features.fuse_pm25(spark, spark.createDataFrame(rows, PM25_SCHEMA), context)
        got = sorted((r["station_id"], r["hour_start"], r["value_ug_m3"]) for r in fused.collect())
        mapped = [r for r in rows if not r["station_id"].startswith("unmapped")]
        expected = sorted((r["station_id"], r["hour_start"], r["value_ug_m3"])
                          for r in fuse_hours(mapped, location_id="open-meteo:x"))
        self.assertEqual(got, expected)
        self.assertEqual([v for _, _, v in got], [30.0, 27.0, 22.0])
        self.assertEqual(fused.columns, spark.createDataFrame(rows, PM25_SCHEMA).columns)

    def test_fused_context_maps_each_city_to_its_weather(self):
        context = BatchContext(mappings={"schema_version": 1, "mappings": [
            {"station_id": "openaq:7", "location_id": "open-meteo:x", "model": MODEL}]})
        mapped = {m["station_id"]: m["location_id"]
                  for m in features.fused_context(context).mappings}
        self.assertEqual(mapped["fused:x"], "open-meteo:x")

    def test_a_named_source_keeps_only_its_mapped_stations(self):
        rows = [row("openaq:7", 0, 30.0), row("open-meteo-aq:x", 0, 20.0),
                row("open-meteo-aq:unmapped", 0, 21.0)]
        context = BatchContext(mappings={"schema_version": 1, "mappings": [
            {"station_id": s, "location_id": "open-meteo:x", "model": MODEL}
            for s in ("openaq:7", "open-meteo-aq:x")]})
        frame = spark.createDataFrame(rows, PM25_SCHEMA)

        def stations(source):
            kept, _ = features.apply_pm25_source(spark, frame, context, source)
            return sorted(r["station_id"] for r in kept.collect())

        self.assertEqual(stations("open-meteo-aq"), ["open-meteo-aq:x"])
        self.assertEqual(stations("fused"), ["fused:x"])
        self.assertEqual(len(stations(None)), 3)


if __name__ == "__main__":
    unittest.main()
