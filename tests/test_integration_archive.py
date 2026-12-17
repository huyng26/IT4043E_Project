"""Opt-in archive test against a real Kafka broker and, optionally, real HDFS.

    URBAN_AIR_INTEGRATION=1 URBAN_AIR_KAFKA=kafka:29092 \\
        [URBAN_AIR_HDFS=hdfs://hdfs-namenode:8020/integration-tests] \\
        python -m unittest tests.test_integration_archive -v

Needs pyspark 3.5 with Java 17 and the Kafka connector; docs/deployment.md#operations has a
container command. It only ever touches topics named ``itest-<random>`` that it
created itself, and one new random directory, both removed afterwards.
"""

import os
import socket
import tempfile
import time
import unittest
import uuid
from unittest import mock

KAFKA = os.getenv("URBAN_AIR_KAFKA", "")
VALUES = [b"{}", None, b"", b"\xff\xfe\x00", b"a\r\nb\x00", b'{"value": 1}']
PARTITIONS = 3


def skip_reason():
    if os.getenv("URBAN_AIR_INTEGRATION") != "1":
        return "opt-in: set URBAN_AIR_INTEGRATION=1"
    if not KAFKA:
        return "URBAN_AIR_KAFKA is not set to host:port"
    try:
        import pyspark  # noqa: F401
    except ImportError:
        return "pyspark is not installed"
    host, _, port = KAFKA.partition(":")
    try:
        socket.create_connection((host, int(port)), 5).close()
    except (OSError, ValueError) as error:
        return f"Kafka at {KAFKA} is unreachable: {error}"
    return None


class Crash(Exception):
    """Must be an Exception: anything else kills py4j's callback thread and hangs."""


class ArchiveIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        reason = skip_reason()
        if reason:
            raise unittest.SkipTest(reason)
        from pyspark.sql import SparkSession

        from streaming.spark import KAFKA_PACKAGE

        builder = (
            SparkSession.builder.master("local[2]")
            .appName("archive-integration")
            .config("spark.driver.memory", "768m")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.hadoop.dfs.replication", os.getenv("URBAN_AIR_HDFS_REPLICATION", "2"))
        )
        package = os.getenv("SPARK_KAFKA_PACKAGE", KAFKA_PACKAGE)
        if package:
            builder = builder.config("spark.jars.packages", package)
        cls.spark = builder.getOrCreate()
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        properties = cls.spark._jvm.java.util.Properties()
        properties.put("bootstrap.servers", KAFKA)
        cls.admin = cls.spark._jvm.org.apache.kafka.clients.admin.AdminClient.create(properties)
        cls.addClassCleanup(cls.admin.close)

    def setUp(self):
        self.name = f"itest-{uuid.uuid4().hex}"
        self.create_topic()
        self.addCleanup(self.delete_topic)
        hdfs = os.getenv("URBAN_AIR_HDFS")
        if hdfs:
            from streaming.archive import open_filesystem

            self.root = f"{hdfs.rstrip('/')}/{self.name}"
            self.addCleanup(lambda: open_filesystem(hdfs).remove_tree(self.name))
        else:
            temp = tempfile.TemporaryDirectory()
            self.addCleanup(temp.cleanup)
            self.root = temp.name

    # Kafka fixtures
    def create_topic(self):
        topic = self.spark._jvm.org.apache.kafka.clients.admin.NewTopic(
            self.name, self.spark._jvm.java.util.Optional.of(PARTITIONS),
            self.spark._jvm.java.util.Optional.empty(),
        )  # fmt: skip
        self.admin.createTopics([topic]).all().get()

    def delete_topic(self):
        assert self.name.startswith("itest-")
        self.admin.deleteTopics([self.name]).all().get()

    def publish(self, count, start=0):
        """Returns the expected (key, value, headers) of each record, in any order."""
        rows = []
        for number in range(start, start + count):
            value = VALUES[number % len(VALUES)]
            headers = [("n", str(number).encode()), ("raw", b"\xff"), ("raw", None)]
            rows.append((f"\x00key-{number}".encode(), value, headers))
        schema = (
            "key binary, value binary, headers array<struct<key:string,value:binary>>, "
            "partition int"
        )
        data = [
            (
                bytearray(key),
                None if value is None else bytearray(value),
                [(k, None if v is None else bytearray(v)) for k, v in headers],
                index % PARTITIONS,
            )
            for index, (key, value, headers) in enumerate(rows)
        ]
        (
            self.spark.createDataFrame(data, schema)
            .write.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("includeHeaders", "true")
            .option("topic", self.name)
            .save()
        )
        return rows

    # Archive under test
    def archive(self, **options):
        from streaming.archive import run_archive

        return run_archive(
            self.spark, root=self.root, dataset="experiment", run_id="itest",
            topics=(self.name,), bootstrap_servers=KAFKA, available_now=True, **options,
        )  # fmt: skip

    def log(self):
        from streaming.archive import ArchiveLog, open_filesystem

        return ArchiveLog(open_filesystem(self.root), "experiment", "itest")

    def replayed(self):
        from streaming.archive import cutoff_document, read_archive

        def plain(value):
            return None if value is None else bytes(value)

        rows = read_archive(self.spark, self.root, cutoff_document(self.log())).collect()
        return [
            (plain(r.key), plain(r.value), [(h.key, plain(h.value)) for h in r.headers])
            for r in rows
        ]

    def assert_archived(self, expected):
        from streaming.archive import verify

        self.assertEqual(sorted(self.replayed(), key=repr), sorted(expected, key=repr))
        self.assertEqual(verify(self.log())["errors"], [])

    def crash(self, owner, name, *, after):
        """Run the archiver and kill it around one internal call."""
        original = getattr(owner, name)

        def dying(*args, **kwargs):
            if after:
                original(*args, **kwargs)
            raise Crash

        # foreachBatch runs in this process, so Spark sees the failure and the
        # query ends without recording the batch in its checkpoint.
        with mock.patch.object(owner, name, dying), self.assertRaises(Exception):
            self.archive()

    def test_incremental_archive_replays_byte_for_byte(self):
        expected = self.publish(20)
        self.archive()
        self.assert_archived(expected)
        expected += self.publish(11, start=20)
        self.archive()
        self.archive()  # nothing new
        self.assert_archived(expected)

    def test_restart_before_manifest_commit(self):
        from streaming.archive import ArchiveLog, verify

        expected = self.publish(9)
        self.crash(ArchiveLog, "commit", after=False)
        self.assertEqual(self.log().load().files, [])
        self.archive()
        self.assert_archived(expected)
        self.assertEqual(len(verify(self.log())["orphan_files"]), 1)

    def test_restart_after_commit_before_checkpoint(self):
        from streaming.archive import ArchiveLog

        expected = self.publish(9)
        self.crash(ArchiveLog, "commit", after=True)
        self.assert_archived(expected)
        files = self.log().load().files
        self.archive()
        self.assertEqual(self.log().load().files, files)
        self.assert_archived(expected)

    def test_lost_checkpoint_resumes_from_the_manifest(self):
        from streaming.archive import open_filesystem

        expected = self.publish(6)
        self.archive()
        open_filesystem(self.root).remove_tree("checkpoints")
        expected += self.publish(6, start=6)
        self.archive()
        self.assert_archived(expected)

    def test_storage_fences_a_second_writer(self):
        from streaming.archive import ArchiveLog, ConflictError, open_filesystem

        old, new = (
            ArchiveLog(open_filesystem(self.root), "experiment", "itest").load() for _ in range(2)
        )
        new.claim({})
        with self.assertRaises(ConflictError):
            old.claim({})

    def expire(self, below):
        jvm = self.spark._jvm
        # py4j cannot look this static method up: an instance method shares its name.
        kind = jvm.java.lang.Class.forName(
            "org.apache.kafka.clients.admin.RecordsToDelete",
            True,
            jvm.java.lang.Thread.currentThread().getContextClassLoader(),
        )
        before = next(
            m for m in kind.getMethods()
            if m.getName() == "beforeOffset" and m.getParameterCount() == 1
        )  # fmt: skip
        argument = self.spark.sparkContext._gateway.new_array(jvm.java.lang.Object, 1)
        argument[0] = below
        request = jvm.java.util.HashMap()
        for partition in range(PARTITIONS):
            request.put(
                jvm.org.apache.kafka.common.TopicPartition(self.name, partition),
                before.invoke(None, argument),
            )
        self.admin.deleteRecords(request).all().get()

    def test_expired_kafka_range_blocks_until_acknowledged(self):
        from streaming.archive import cutoff_document

        expected = self.publish(6)
        self.archive()
        before = cutoff_document(self.log())
        self.publish(6, start=6)  # offsets 2 and 3 of every partition
        self.expire(below=4)
        late = self.publish(3, start=12)
        with self.assertRaises(Exception):
            self.archive()
        after = cutoff_document(self.log())
        self.assertEqual(after["cutoff"], before["cutoff"])
        self.assertEqual(after["files"], before["files"])
        self.archive(gap_epochs={self.name: "gap1"})
        self.assert_archived(expected + late)
        self.assertEqual(len(cutoff_document(self.log())["cutoff"]), 2 * PARTITIONS)

    def test_recreated_topic_gets_a_new_epoch(self):
        from streaming.archive import cutoff_document

        first = self.publish(6)
        self.archive()
        self.delete_topic()
        for _ in range(30):
            try:
                self.create_topic()
                break
            except Exception:  # deletion is asynchronous
                time.sleep(1)
        second = self.publish(3, start=6)
        self.archive()
        self.assert_archived(first + second)
        epochs = {item["topic_epoch"] for item in cutoff_document(self.log())["cutoff"]}
        self.assertEqual(len(epochs), 2)


if __name__ == "__main__":
    unittest.main()
