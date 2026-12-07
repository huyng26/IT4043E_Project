"""Raw archive commit protocol: crash points, gaps, fencing and byte fidelity.

The protocol does not care about the file format, so these tests use a small
base64 file as a stand-in for Parquet. ``ArchiveSparkTests`` covers real Parquet.
"""

import base64
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path

from streaming.archive import (
    DATASET_TOPICS, ArchiveError, ArchiveLog, ConflictError, CorruptArchiveError, GapError, Key,
    LocalFileSystem, archive_batch, checkpoint_path, cutoff_document, main, open_filesystem, verify,
)  # fmt: skip

NOW = datetime(2026, 12, 7, 23, 59, tzinfo=UTC)
TOPIC = "air_quality_raw"
EPOCHS = {TOPIC: "epoch-1"}
# Null, empty, invalid UTF-8, embedded newlines and NULs must all survive.
VALUES = [b'{"value": 12.5}', None, b"", b"\xff\xfe\x00not utf-8", b"line\r\nline\x00", b"\x80"]


class Crash(BaseException):
    """Like SIGKILL: not an Exception, so no handler can tidy up after it."""


def records(count, partition=0, start=0):
    return [
        {
            "topic": TOPIC,
            "partition": partition,
            "offset": offset,
            "key": VALUES[(offset + 1) % len(VALUES)],
            "value": VALUES[offset % len(VALUES)],
            "headers": [("h", b"\xff"), ("h", None)] if offset % 2 else [],
        }
        for offset in range(start, start + count)
    ]


def observed(rows):
    groups = {}
    for row in rows:
        groups.setdefault((row["topic"], row["partition"]), []).append(row["offset"])
    return [
        {
            "topic": topic,
            "partition": partition,
            "first_offset": min(offsets),
            "last_offset": max(offsets),
            "record_count": len(offsets),
        }
        for (topic, partition), offsets in groups.items()
    ]


def encode(value):
    if isinstance(value, bytes):
        return {"b64": base64.b64encode(value).decode()}
    if isinstance(value, (list, tuple)):
        return [encode(item) for item in value]
    return value


def decode(value):
    if isinstance(value, dict):
        return base64.b64decode(value["b64"])
    if isinstance(value, list):
        return [decode(item) for item in value]
    return value


class CrashingFileSystem(LocalFileSystem):
    """Dies just before or just after one chosen operation."""

    def __init__(self, root, operation=None, target="", when="before"):
        super().__init__(root)
        self.operation, self.target, self.when = operation, target, when

    def _maybe(self, operation, path, action):
        hit = operation == self.operation and self.target in path
        if hit and self.when == "before":
            raise Crash
        action()
        if hit:
            raise Crash

    def move(self, source, target):
        self._maybe("move", target, lambda: LocalFileSystem.move(self, source, target))

    def remove_tree(self, path):
        self._maybe("remove_tree", path, lambda: LocalFileSystem.remove_tree(self, path))


class ArchiveTestCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def log(self, fs=None, dataset="live", run_id="live"):
        return ArchiveLog(fs or LocalFileSystem(self.root), dataset, run_id).load()

    def writer(self, rows, log, *, stop_after=None):
        """Stand-in for the Spark staged writer: one file per Kafka partition."""

        def write(staging, ranges):
            files = []
            for number, (key, (first, last)) in enumerate(sorted(ranges.items())):
                lines = [
                    json.dumps({k: encode(v) for k, v in row.items()})
                    for row in rows
                    if row["topic"] == key.topic
                    and row["partition"] == key.partition
                    and first <= row["offset"] <= last
                ]
                path = f"{staging}/{key.topic}/part-{number}.parquet"
                data = ("\n".join(lines) + "\n").encode()
                if stop_after is not None:
                    log.fs.write_new(path, data[:stop_after])
                    raise Crash
                log.fs.write_new(path, data)
                files.append(
                    {
                        "path": path,
                        "sha256": log.fs.sha256(path),
                        "topic": key.topic,
                        "record_count": len(lines),
                        "ranges": [
                            {
                                "topic_epoch": key.topic_epoch,
                                "partition": key.partition,
                                "start_offset": first,
                                "end_offset": last,
                            }
                        ],
                    }
                )
            return files

        return write

    def archive(self, rows, log=None, *, epochs=EPOCHS, **options):
        log = log or self.log()
        return archive_batch(
            log, observed(rows), epochs, NOW, self.writer(rows, log, **options)
        )

    def replay(self):
        """Read back exactly what a cutoff document exposes."""
        document = cutoff_document(self.log())
        found = []
        for item in document["files"]:
            for line in (self.root / item["path"]).read_text().splitlines():
                found.append({k: decode(v) for k, v in json.loads(line).items()})
        return found

    def assert_replays(self, rows):
        normal = [{**row, "headers": [list(h) for h in row["headers"]]} for row in rows]
        order = lambda row: (row["partition"], row["offset"])  # noqa: E731
        self.assertEqual(sorted(self.replay(), key=order), sorted(normal, key=order))


class CommitTests(ArchiveTestCase):
    def test_bytes_replay_exactly(self):
        rows = records(12) + records(7, partition=2)
        self.archive(rows)
        self.assert_replays(rows)

    def test_cutoff_document_matches_interface_a(self):
        self.archive(records(5) + records(3, partition=1))
        self.archive(records(4, start=5))
        document = cutoff_document(self.log())
        self.assertEqual(
            set(document),
            {"schema_version", "dataset", "run_id", "manifest_id", "manifest_sha256", "cutoff", "files"},
        )  # fmt: skip
        base = {"topic": TOPIC, "topic_epoch": "epoch-1", "start_offset": 0}
        self.assertEqual(
            document["cutoff"],
            [{**base, "partition": 0, "end_offset": 8}, {**base, "partition": 1, "end_offset": 2}],
        )
        self.assertEqual(sum(f["record_count"] for f in document["files"]), 12)
        for item in document["files"]:
            self.assertEqual(set(item), {"path", "sha256", "record_count", "topic"})
            self.assertTrue(
                item["path"].startswith(f"raw/live/live/{TOPIC}/date=2026-12-07/"), item["path"]
            )
            data = (self.root / item["path"]).read_bytes()
            self.assertEqual(item["sha256"], hashlib.sha256(data).hexdigest())
        manifest = self.root / f"archive-manifests/live/live/{document['manifest_id']}.json"
        self.assertEqual(
            document["manifest_sha256"], hashlib.sha256(manifest.read_bytes()).hexdigest()
        )

    def test_an_older_manifest_can_be_frozen(self):
        self.archive(records(5))
        self.archive(records(5, start=5))
        document = cutoff_document(self.log(), "000000000001")
        self.assertEqual(document["cutoff"][0]["end_offset"], 4)
        self.assertEqual(document["files"], cutoff_document(self.log())["files"][:1])
        with self.assertRaises(ArchiveError):
            cutoff_document(self.log(), "000000000009")

    def test_a_replayed_batch_is_a_no_op(self):
        rows = records(5)
        self.archive(rows)
        before = cutoff_document(self.log())
        self.assertEqual(self.archive(rows), {})
        self.assertEqual(cutoff_document(self.log()), before)

    def test_an_overlapping_batch_keeps_only_new_records(self):
        self.archive(records(5))
        self.archive(records(6, start=2))
        self.assert_replays(records(8))

    def test_nothing_archived_is_not_an_empty_cutoff(self):
        log = self.log()
        log.claim({Key(TOPIC, "epoch-1", 0): 0})
        with self.assertRaisesRegex(ArchiveError, "nothing has been archived"):
            cutoff_document(self.log())


class CrashTests(ArchiveTestCase):
    """After each crash the next run must recover exactly the same records."""

    ROWS = records(10)
    FIRST, REST = ROWS[:4], ROWS[4:]

    def crash(self, operation=None, target="", when="before", **options):
        self.archive(self.FIRST)
        log = self.log(CrashingFileSystem(self.root, operation, target, when))
        with self.assertRaises(Crash):
            self.archive(self.REST, log, **options)

    def recover(self, *, orphans, committed=False):
        self.assert_replays(self.ROWS if committed else self.FIRST)
        self.assertEqual(self.archive(self.REST) == {}, committed)
        self.assert_replays(self.ROWS)
        report = verify(self.log())
        self.assertEqual(report["errors"], [])
        self.assertEqual(len(report["orphan_files"]), orphans)

    def test_before_file_close(self):
        self.crash(stop_after=20)
        self.recover(orphans=0)

    def test_after_close_before_rename(self):
        self.crash("move", "raw/", "before")
        self.recover(orphans=0)

    def test_after_rename_before_manifest_commit(self):
        self.crash("move", "archive-manifests/", "before")
        self.recover(orphans=1)

    def test_after_commit_before_checkpoint(self):
        # Spark did not record the batch, so it delivers the same offsets again.
        self.crash("move", "archive-manifests/", "after")
        self.recover(orphans=0, committed=True)

    def test_after_commit_before_staging_cleanup(self):
        self.crash("remove_tree", "", "before")
        self.recover(orphans=0, committed=True)


class GapTests(ArchiveTestCase):
    def test_missing_kafka_range_blocks_the_cutoff(self):
        self.archive(records(5))
        before = cutoff_document(self.log())
        with self.assertRaisesRegex(GapError, "need offset 5, Kafka gave 8"):
            self.archive(records(4, start=8))
        self.assertEqual(cutoff_document(self.log()), before)
        self.archive(records(7, start=5))  # the range turned up after all
        self.assert_replays(records(12))

    def test_a_gap_in_one_partition_blocks_the_whole_batch(self):
        self.archive(records(2) + records(2, partition=1))
        with self.assertRaises(GapError):
            self.archive(records(2, start=2) + records(2, partition=1, start=3))
        self.assert_replays(records(2) + records(2, partition=1))

    def test_hole_inside_a_batch(self):
        rows = [row for row in records(6) if row["offset"] != 3]
        with self.assertRaisesRegex(GapError, "hole inside offsets 0..5"):
            self.archive(rows)

    def test_expired_start_is_recorded_not_hidden(self):
        log = self.log()
        log.claim({Key(TOPIC, "epoch-1", 0): 40})
        self.archive(records(3, start=40), log)
        self.assertEqual(cutoff_document(self.log())["cutoff"][0]["start_offset"], 40)

    def test_first_batch_must_begin_where_the_claim_said(self):
        log = self.log()
        log.claim({Key(TOPIC, "epoch-1", 0): 40})
        with self.assertRaises(GapError):
            self.archive(records(3, start=41), log)

    def test_a_partition_nobody_claimed_must_begin_at_zero(self):
        with self.assertRaises(GapError):
            self.archive(records(3, start=7))

    def test_writer_that_drops_records_cannot_commit(self):
        log = self.log()
        rows = records(5)

        def short(staging, ranges):
            files = self.writer(rows, log)(staging, ranges)
            files[0]["ranges"][0]["end_offset"] -= 1
            files[0]["record_count"] -= 1
            return files

        with self.assertRaisesRegex(ArchiveError, "expected"):
            archive_batch(log, observed(rows), EPOCHS, NOW, short)
        self.assertEqual(self.log().sequence, 0)


class EpochTests(ArchiveTestCase):
    @staticmethod
    def topics(epoch, earliest):
        return {TOPIC: {"epoch": epoch, "partitions": {0: earliest}}}

    def test_resumes_after_the_committed_end(self):
        self.archive(records(5))
        starts = self.log().starting_offsets(self.topics("epoch-1", 0))
        self.assertEqual(starts, {Key(TOPIC, "epoch-1", 0): 5})

    def test_expired_resume_point_is_not_moved_to_earliest(self):
        self.archive(records(5))
        starts = self.log().starting_offsets(self.topics("epoch-1", 900))
        self.assertEqual(starts, {Key(TOPIC, "epoch-1", 0): 5})

    def test_recreated_topic_starts_a_separate_range(self):
        self.archive(records(5))
        log = self.log()
        log.claim(log.starting_offsets(self.topics("epoch-2", 0)))
        self.archive(records(3), log, epochs={TOPIC: "epoch-2"})
        ranges = {
            c["topic_epoch"]: (c["start_offset"], c["end_offset"])
            for c in cutoff_document(self.log())["cutoff"]
        }
        self.assertEqual(ranges, {"epoch-1": (0, 4), "epoch-2": (0, 2)})

    def test_epoch_change_without_claim_is_refused(self):
        self.archive(records(5))
        with self.assertRaisesRegex(ArchiveError, "epoch changed"):
            self.archive(records(3), epochs={TOPIC: "epoch-2"})

    def test_replaced_epoch_cannot_come_back(self):
        log = self.log()
        log.claim({Key(TOPIC, "epoch-1", 0): 0})
        log.claim({Key(TOPIC, "epoch-2", 0): 0})
        with self.assertRaisesRegex(ArchiveError, "already replaced"):
            log.claim({Key(TOPIC, "epoch-1", 0): 0})

    def test_acknowledged_gap_never_archives_a_record_twice(self):
        self.archive(records(5))
        log = self.log()
        lost = log.starting_offsets(self.topics("epoch-1+gap1", 900))
        self.assertEqual(lost, {Key(TOPIC, "epoch-1+gap1", 0): 900})
        intact = log.starting_offsets(self.topics("epoch-1+gap1", 2))
        self.assertEqual(intact, {Key(TOPIC, "epoch-1+gap1", 0): 5})

    def test_checkpoint_changes_with_the_epoch(self):
        paths = {
            checkpoint_path("/a", "live", "live", {TOPIC: epoch}) for epoch in ("one", "two")
        }
        self.assertEqual(len(paths), 2)


class FencingTests(ArchiveTestCase):
    def test_new_writer_fences_the_old_one(self):
        old = self.log()
        self.archive(records(3), old)
        new = self.log()
        new.claim({})
        with self.assertRaises(ConflictError):
            self.archive(records(3, start=3), old)
        self.archive(records(3, start=3), new)
        self.assert_replays(records(6))

    def test_concurrent_commits_have_one_winner(self):
        first, second = self.log(), self.log()
        self.archive(records(3), first)
        with self.assertRaises(ConflictError):
            self.archive(records(5), second)
        self.assert_replays(records(3))
        self.assertEqual(len(verify(self.log())["orphan_files"]), 1)

    def test_move_never_replaces_a_file(self):
        fs = LocalFileSystem(self.root)
        fs.write_new("a", b"old")
        fs.write_new("b", b"new")
        with self.assertRaises(FileExistsError):
            fs.move("b", "a")
        self.assertEqual(fs.read_bytes("a"), b"old")


class CorruptionTests(ArchiveTestCase):
    def setUp(self):
        super().setUp()
        self.archive(records(4))
        self.archive(records(4, start=4))

    def manifest(self, number):
        return self.root / f"archive-manifests/live/live/{number:012d}.json"

    def assert_blocked(self, message):
        report = verify(ArchiveLog(LocalFileSystem(self.root), "live", "live"))
        self.assertRegex("; ".join(report["errors"]), message)
        with self.assertRaisesRegex(CorruptArchiveError, message):
            cutoff_document(ArchiveLog(LocalFileSystem(self.root), "live", "live"))

    def test_one_flipped_bit(self):
        path = self.root / self.log().files[1]["path"]
        data = bytearray(path.read_bytes())
        data[3] ^= 1
        path.write_bytes(data)
        self.assert_blocked("checksum mismatch")

    def test_missing_file(self):
        (self.root / self.log().files[0]["path"]).unlink()
        self.assert_blocked("missing file")

    def test_edited_manifest_breaks_the_chain(self):
        text = self.manifest(1).read_text()
        self.manifest(1).write_text(text.replace('"committed_at":"20', '"committed_at":"19'))
        self.assert_blocked("unexpected previous_sha256")

    def test_deleted_manifest(self):
        self.manifest(1).unlink()
        self.assert_blocked("missing numbers")

    def test_truncated_manifest(self):
        self.manifest(2).write_bytes(self.manifest(2).read_bytes()[:40])
        self.assert_blocked("invalid manifest 2")

    def test_cutoff_that_overstates_its_files(self):
        manifest = json.loads(self.manifest(2).read_text())
        manifest["cutoff"][0]["end_offset"] += 1
        self.manifest(2).write_text(json.dumps(manifest))
        self.assert_blocked("cutoff contradicts")

    def test_orphans_are_reported_but_harmless(self):
        orphan = self.root / f"raw/live/live/{TOPIC}/date=2026-12-07/orphan.parquet"
        orphan.write_bytes(b"left by a crash")
        report = verify(self.log())
        self.assertEqual((report["errors"], len(report["orphan_files"])), ([], 1))
        self.assert_replays(records(8))


class ScopeTests(ArchiveTestCase):
    def test_topic_allowlists_match_the_producers(self):
        from streaming.quality.contracts import REPLAY_TOPIC
        from streaming.quality.contracts_v2 import MODE_TOPICS

        self.assertEqual(
            set(DATASET_TOPICS["experiment"]), {REPLAY_TOPIC, *MODE_TOPICS.values()}
        )
        self.assertFalse(set(DATASET_TOPICS["live"]) & set(DATASET_TOPICS["experiment"]))

    @unittest.skipUnless(importlib.util.find_spec("pymongo"), "needs the collectors extra")
    def test_live_topics_match_the_speed_job(self):
        from streaming.processing import TOPICS

        self.assertEqual(DATASET_TOPICS["live"], TOPICS)

    def test_live_and_experiment_never_share_a_namespace(self):
        for dataset, run_id in (
            ("live", "run-1"), ("experiment", "live"), ("experiment", "../live"),
            ("experiment", "a/b"), ("experiment", ".."), ("other", "x"),
        ):  # fmt: skip
            with self.subTest(dataset=dataset, run_id=run_id), self.assertRaises(ValueError):
                ArchiveLog(None, dataset, run_id)

    def test_unknown_storage_scheme(self):
        with self.assertRaises(ValueError):
            open_filesystem("s3://bucket/archive")


class CommandTests(ArchiveTestCase):
    def call(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = main([*argv[:1], "--root", str(self.root), "--dataset", "live", *argv[1:]])
        return code, out.getvalue(), err.getvalue()

    def test_verify_and_cutoff(self):
        self.archive(records(3))
        self.assertEqual(self.call("verify")[0], 0)
        output = self.root / "cutoff.json"
        self.assertEqual(self.call("cutoff", "--output", str(output))[0], 0)
        self.assertEqual(json.loads(output.read_text()), cutoff_document(self.log()))

    def test_corruption_fails_and_writes_no_cutoff(self):
        self.archive(records(3))
        (self.root / self.log().files[0]["path"]).write_bytes(b"damaged")
        self.assertEqual(self.call("verify")[0], CorruptArchiveError.exit_code)
        output = self.root / "cutoff.json"
        code, _, err = self.call("cutoff", "--output", str(output))
        self.assertEqual(code, CorruptArchiveError.exit_code)
        self.assertIn("checksum mismatch", err)
        self.assertFalse(output.exists())

    def test_run_refuses_topics_of_the_other_dataset(self):
        code, _, err = self.call("run", "--topics", "quality_replay_raw")
        self.assertEqual(code, 2)
        self.assertIn("must be a subset", err)

    def test_verify_needs_only_the_standard_library(self):
        self.archive(records(3))
        script = (
            "import sys; sys.modules.update(dict.fromkeys(['pyspark','pymongo','kafka']));"
            "from streaming.archive import main; sys.exit(main(sys.argv[1:]))"
        )
        argv = ["verify", "--root", str(self.root), "--dataset", "live"]
        repo = Path(__file__).resolve().parents[1]
        done = subprocess.run(
            [sys.executable, "-c", script, *argv], cwd=repo, capture_output=True, text=True
        )
        self.assertEqual(done.returncode, 0, done.stderr)


@unittest.skipUnless(
    os.getenv("URBAN_AIR_SPARK_TESTS") == "1",
    "opt-in: set URBAN_AIR_SPARK_TESTS=1 with pyspark 3.5 and Java 17 installed",
)
class ArchiveSparkTests(ArchiveTestCase):
    """Real Parquet through Spark, without Kafka."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("archive-tests")
            .config("spark.driver.memory", "768m")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

    def batch(self, rows):
        schema = (
            "topic string, partition int, offset long, key binary, value binary, "
            "headers array<struct<key:string,value:binary>>, timestamp timestamp"
        )
        data = [
            (r["topic"], r["partition"], r["offset"], *(
                bytearray(v) if v is not None else None for v in (r["key"], r["value"])
            ), [(k, bytearray(v) if v is not None else None) for k, v in r["headers"]] or None, NOW)
            for r in rows
        ]  # fmt: skip
        return self.spark.createDataFrame(data, schema)

    def write(self, rows, log=None, epochs=EPOCHS):
        from streaming.archive import write_batch

        write_batch(
            self.batch(rows), 0, log=log or self.log(), epochs=epochs, current_epochs=lambda: epochs
        )

    def read(self):
        from streaming.archive import read_archive

        return read_archive(self.spark, str(self.root), cutoff_document(self.log()))

    def test_parquet_replays_byte_for_byte_after_a_crash(self):
        first, rest = records(7) + records(5, partition=1), records(6, start=7)
        self.write(first)
        log = self.log(CrashingFileSystem(self.root, "move", "archive-manifests/", "before"))
        with self.assertRaises(Crash):
            self.write(rest, log)
        self.write(first)  # redelivered: no new manifest
        self.write(rest)
        self.assertEqual(verify(self.log())["errors"], [])
        self.assertEqual(len(verify(self.log())["orphan_files"]), 1)
        fields = ("topic", "partition", "offset", "key", "value")
        found = {}
        for row in self.read().collect():
            value = bytes(row.value) if row.value is not None else None
            self.assertEqual(
                row.value_sha256, None if value is None else hashlib.sha256(value).hexdigest()
            )
            self.assertEqual((row.dataset, row.run_id, row.topic_epoch), ("live", "live", "epoch-1"))
            headers = [(h.key, bytes(h.value) if h.value is not None else None) for h in row.headers]
            found[row.partition, row.offset] = (
                *(bytes(row[f]) if isinstance(row[f], bytearray) else row[f] for f in fields),
                headers,
            )
        expected = {
            (r["partition"], r["offset"]): (*(r[f] for f in fields), r["headers"])
            for r in first + rest
        }
        self.assertEqual(found, expected)

    def test_parquet_schema_is_interface_b(self):
        self.write(records(2))
        self.assertEqual(
            [(f.name, f.dataType.simpleString()) for f in self.read().schema],
            [
                ("dataset", "string"), ("run_id", "string"), ("topic", "string"),
                ("topic_epoch", "string"), ("partition", "int"), ("offset", "bigint"),
                ("key", "binary"), ("value", "binary"),
                ("headers", "array<struct<key:string,value:binary>>"),
                ("kafka_timestamp", "timestamp"), ("captured_at", "timestamp"),
                ("value_sha256", "string"),
            ],
        )  # fmt: skip

    def test_manifest_protocol_through_the_hadoop_client(self):
        """HadoopFileSystem over file://; real HDFS needs the integration harness."""
        from streaming.archive import HadoopFileSystem

        fs = HadoopFileSystem(self.root.as_uri())
        log = self.log(fs)
        self.archive(records(5), log)
        self.archive(records(5, start=5), self.log(fs))
        self.assertEqual(verify(self.log(fs))["errors"], [])
        self.assertEqual(cutoff_document(self.log(fs)), cutoff_document(self.log()))
        with self.assertRaises(ConflictError):
            log.claim({})


if __name__ == "__main__":
    unittest.main()
