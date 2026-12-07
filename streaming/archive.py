"""Immutable raw archive: Kafka -> checksummed Parquet -> chained offset manifests.

    python -m streaming.archive run    --root <root> --dataset live
    python -m streaming.archive verify --root <root> --dataset live
    python -m streaming.archive cutoff --root <root> --dataset live --output cutoff.json

Every record is kept exactly as Kafka delivered it, including null or undecodable
values; no rule or parser runs here. ``--root`` is a local path or ``hdfs://host:port/path``.

One batch commits in this order: write and close staged files, checksum them,
rename them under ``raw/``, then publish the next manifest. Only files named by a
manifest exist for a reader, so a crash anywhere earlier leaves a harmless orphan.

Manifests are numbered 1, 2, 3... and each holds the SHA-256 of its predecessor.
Publishing number N+1 fails if it already exists. A writer numbers from the head
it loaded at startup and immediately publishes a claim, so an older writer that
is still running collides on its next commit and stops.

Offset contiguity assumes non-transactional, non-compacted topics, which is what
this project uses: any hole is treated as lost data and blocks the cutoff.

Only ``run`` and HDFS access need Spark; the protocol itself is standard library.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

from models import canonical_json

SCHEMA_VERSION = 1
# Exact allowlists, so a live archive can never contain experiment records.
DATASET_TOPICS = {
    "live": ("air_quality_raw", "weather_raw", "air_quality_latest", "source_catalog"),
    "experiment": ("quality_replay_raw", "quality_replay_normal", "quality_replay_noisy"),
}
_SAFE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_MANIFEST_NAME = re.compile(r"([0-9]{12})\.json")


class ArchiveError(Exception):
    """The archive cannot proceed; committed data is untouched."""

    exit_code = 2


class GapError(ArchiveError):
    """A required Kafka range is missing, so the cutoff must not advance."""

    exit_code = 3


class ConflictError(ArchiveError):
    """Another writer owns this archive namespace."""

    exit_code = 4


class CorruptArchiveError(ArchiveError):
    """Committed manifests or files do not match their recorded checksums."""

    exit_code = 5


class Key(NamedTuple):
    topic: str
    topic_epoch: str
    partition: int


# --- Filesystem boundary -----------------------------------------------------
# All paths are relative to the archive root and use "/".


class LocalFileSystem:
    def __init__(self, root):
        self.root = Path(root).resolve()

    def url(self, path):
        return f"file://{self.root / path}"  # Hadoop paths are not percent-encoded

    def read_bytes(self, path):
        return (self.root / path).read_bytes()

    def sha256(self, path):
        with (self.root / path).open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    def exists(self, path):
        return (self.root / path).is_file()

    def list_files(self, path):
        base = self.root / path
        return sorted(
            p.relative_to(self.root).as_posix() for p in base.rglob("*") if p.is_file()
        )

    def write_new(self, path, data):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as stream:
            stream.write(data)

    def move(self, source, target):
        """Durable rename that raises FileExistsError instead of overwriting."""
        source, target = self.root / source, self.root / target
        target.parent.mkdir(parents=True, exist_ok=True)
        _fsync(source)
        os.link(source, target)  # atomic, and unlike rename it never replaces
        source.unlink()
        directory = target.parent
        while True:  # new parent directories need syncing as well
            _fsync(directory)
            if directory == self.root:
                break
            directory = directory.parent

    def remove_tree(self, path):
        shutil.rmtree(self.root / path, ignore_errors=True)


def _fsync(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class HadoopFileSystem:
    """The same operations through Spark's bundled Hadoop client (driver only)."""

    def __init__(self, root):
        from pyspark import SparkContext

        SparkContext._ensure_initialized()  # starts the JVM without a Spark application
        self._gateway, self._jvm = SparkContext._gateway, SparkContext._jvm
        context = SparkContext._active_spark_context
        conf = (
            context._jsc.hadoopConfiguration()
            if context
            else self._jvm.org.apache.hadoop.conf.Configuration()
        )
        self.root = root.rstrip("/")
        path = self._jvm.org.apache.hadoop.fs.Path(self.root)
        self._fs = path.getFileSystem(conf)
        self._context = self._jvm.org.apache.hadoop.fs.FileContext.getFileContext(
            path.toUri(), conf
        )
        self._root_path = path.toUri().getPath().rstrip("/")

    def _path(self, path):
        return self._jvm.org.apache.hadoop.fs.Path(self.url(path))

    def url(self, path):
        return f"{self.root}/{path}"

    def read_bytes(self, path):
        stream = self._fs.open(self._path(path))
        try:
            return bytes(self._jvm.org.apache.commons.io.IOUtils.toByteArray(stream))
        finally:
            stream.close()

    def sha256(self, path):
        stream = self._fs.open(self._path(path))
        try:  # hashed inside the JVM as a stream; no file content reaches Python
            return self._jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream)
        finally:
            stream.close()

    def exists(self, path):
        target = self._path(path)
        return self._fs.exists(target) and self._fs.getFileStatus(target).isFile()

    def list_files(self, path):
        base = self._path(path)
        if not self._fs.exists(base):
            return []
        found, entries = [], self._fs.listFiles(base, True)
        while entries.hasNext():
            absolute = entries.next().getPath().toUri().getPath()
            found.append(absolute[len(self._root_path) + 1 :])
        return sorted(found)

    def write_new(self, path, data):
        stream = self._fs.create(self._path(path), False)
        try:
            stream.write(bytearray(data))
        finally:
            stream.close()

    def move(self, source, target):
        from py4j.protocol import Py4JJavaError

        target = self._path(target)
        self._fs.mkdirs(target.getParent())
        # FileContext.rename without OVERWRITE is atomic on HDFS and fails if the
        # target exists; FileSystem.rename only returns false.
        no_options = self._gateway.new_array(self._jvm.org.apache.hadoop.fs.Options.Rename, 0)
        try:
            self._context.rename(self._path(source), target, no_options)
        except Py4JJavaError as error:
            if "FileAlreadyExistsException" in str(error.java_exception):
                raise FileExistsError(self.url(str(target))) from error
            raise

    def remove_tree(self, path):
        self._fs.delete(self._path(path), True)


def open_filesystem(root):
    if root.startswith("hdfs://"):
        return HadoopFileSystem(root)
    if "://" in root:
        raise ValueError("archive root must be a local path or an hdfs:// URL")
    return LocalFileSystem(root)


# --- Offsets and manifests ---------------------------------------------------


class ArchiveLog:
    """Committed state of one (dataset, run_id) namespace and its only writer."""

    def __init__(self, fs, dataset, run_id):
        if dataset not in DATASET_TOPICS:
            raise ValueError(f"unknown dataset: {dataset}")
        if not _SAFE_NAME.fullmatch(run_id):
            raise ValueError("run_id must be a plain name without separators")
        if (dataset == "live") != (run_id == "live"):
            raise ValueError('run_id must be "live" for live data and a run ID otherwise')
        self.fs, self.dataset, self.run_id = fs, dataset, run_id
        self.manifest_dir = f"archive-manifests/{dataset}/{run_id}"
        self.raw_dir = f"raw/{dataset}/{run_id}"
        self.staging_dir = f"staging/archive/{dataset}/{run_id}"
        self._reset()

    def _reset(self):
        self.sequence, self.head_sha256 = 0, None
        self.starts: dict[Key, int] = {}  # first offset this archive is responsible for
        self.ends: dict[Key, int] = {}  # last committed offset, inclusive
        self.epochs: dict[str, str] = {}  # current epoch per topic
        self.files: list[dict] = []

    @property
    def manifest_id(self):
        return f"{self.sequence:012d}"

    def load(self, through=None):
        """Read and check the whole chain, or its prefix ending at ``through``."""
        self._reset()
        names = {}
        for path in self.fs.list_files(self.manifest_dir):
            match = _MANIFEST_NAME.fullmatch(path.removeprefix(self.manifest_dir + "/"))
            if match:
                names[int(match[1])] = path
        if sorted(names) != list(range(1, len(names) + 1)):
            raise CorruptArchiveError("manifest chain has missing numbers")
        for sequence in sorted(names):
            if self.manifest_id == through:
                break
            data = self.fs.read_bytes(names[sequence])
            try:
                self._apply(json.loads(data), sequence)
            except (KeyError, TypeError, ValueError) as error:
                raise CorruptArchiveError(f"invalid manifest {sequence}: {error!r}") from error
            self.sequence, self.head_sha256 = sequence, hashlib.sha256(data).hexdigest()
        if through is not None and self.manifest_id != through:
            raise ArchiveError(f"no manifest {through}")
        return self

    def _apply(self, manifest, sequence):
        expected = {
            "schema_version": SCHEMA_VERSION,
            "dataset": self.dataset,
            "run_id": self.run_id,
            "manifest_id": f"{sequence:012d}",
            "previous_sha256": self.head_sha256,
        }
        for field, value in expected.items():
            if manifest[field] != value:
                raise CorruptArchiveError(f"manifest {sequence}: unexpected {field}")
        for item in manifest["starts"]:
            key = Key(item["topic"], item["topic_epoch"], item["partition"])
            if key in self.starts:
                raise CorruptArchiveError(f"manifest {sequence}: start of {key} changed")
            self.starts[key] = item["start_offset"]
            self.ends[key] = item["start_offset"] - 1
            self.epochs[key.topic] = key.topic_epoch
        for key, first, last in _merge_ranges(manifest["files"]):
            if key not in self.ends or first != self.ends[key] + 1:
                raise CorruptArchiveError(f"manifest {sequence}: {key} is not contiguous")
            self.ends[key] = last
        if manifest["cutoff"] != self.cutoff():
            raise CorruptArchiveError(f"manifest {sequence}: cutoff contradicts its files")
        self.files.extend(manifest["files"])

    def cutoff(self):
        return [
            {**key._asdict(), "start_offset": self.starts[key], "end_offset": self.ends[key]}
            for key in sorted(self.ends)
            if self.ends[key] >= self.starts[key]
        ]

    def starting_offsets(self, topics):
        """First offset to read per key.

        ``topics`` maps a topic to ``{"epoch", "partitions": {partition: earliest}}``.
        Normally the archive resumes after its committed end, even if Kafka has
        already expired that position: the query then fails instead of skipping.
        An operator-acknowledged gap epoch (``<id>+<label>``) starts at Kafka's
        earliest record that the previous epoch of the same topic does not hold.
        """
        result = {}
        for topic, info in topics.items():
            for partition, earliest in info["partitions"].items():
                key = Key(topic, info["epoch"], partition)
                if key in self.ends:
                    result[key] = self.ends[key] + 1
                    continue
                held = [
                    end + 1
                    for other, end in self.ends.items()
                    if (other.topic, other.partition) == (topic, partition)
                    and other.topic_epoch.split("+")[0] == key.topic_epoch.split("+")[0]
                ]
                result[key] = max([earliest, *held])
        return result

    def claim(self, starts):
        """Fence older writers and record where newly seen partitions begin."""
        for key in starts:
            retired = {k.topic_epoch for k in self.starts if k.topic == key.topic}
            if key.topic_epoch in retired and key.topic_epoch != self.epochs[key.topic]:
                raise ArchiveError(f"{key.topic}: epoch {key.topic_epoch} was already replaced")
        self._publish({k: v for k, v in starts.items() if k not in self.starts}, [])

    def plan(self, observed, epochs):
        """New inclusive range per key, from one batch's per-partition offset summary.

        Already committed offsets are dropped, which makes a replayed batch a no-op.
        """
        ranges = {}
        for item in observed:
            topic, partition = item["topic"], item["partition"]
            first, last = item["first_offset"], item["last_offset"]
            epoch = epochs[topic]
            if self.epochs.get(topic, epoch) != epoch:
                raise ArchiveError(f"{topic}: epoch changed without a new claim")
            if item["record_count"] != last - first + 1:
                raise GapError(f"{topic}[{partition}]: hole inside offsets {first}..{last}")
            key = Key(topic, epoch, partition)
            # A partition created after the claim is responsible for offset 0 onwards.
            needed = self.ends.get(key, -1) + 1
            if first > needed:
                raise GapError(f"{topic}[{partition}]: need offset {needed}, Kafka gave {first}")
            if last >= needed:
                ranges[key] = (needed, last)
        return ranges

    def commit(self, ranges, files):
        """Publish files that are already durable under their final names."""
        covered = {key: (first, last) for key, first, last in _merge_ranges(files)}
        if covered != ranges:
            raise ArchiveError(f"written files cover {covered}, expected {ranges}")
        self._publish({k: r[0] for k, r in ranges.items() if k not in self.starts}, files)

    def _publish(self, starts, files):
        following = self._copy()
        for key, start in starts.items():
            following.starts[key], following.ends[key] = start, start - 1
        for key, _, last in _merge_ranges(files):
            following.ends[key] = last
        manifest = {
            "schema_version": SCHEMA_VERSION,
            "dataset": self.dataset,
            "run_id": self.run_id,
            "manifest_id": f"{self.sequence + 1:012d}",
            "previous_sha256": self.head_sha256,
            "committed_at": datetime.now(UTC).isoformat(),
            "starts": [{**k._asdict(), "start_offset": v} for k, v in sorted(starts.items())],
            "cutoff": following.cutoff(),
            "files": files,
        }
        # Never publish a manifest that this code would refuse to load.
        self._copy()._apply(manifest, self.sequence + 1)
        data = (canonical_json(manifest) + "\n").encode()
        staged = f"{self.staging_dir}/manifest-{uuid.uuid4().hex}.json"
        self.fs.write_new(staged, data)
        target = f"{self.manifest_dir}/{manifest['manifest_id']}.json"
        try:
            self.fs.move(staged, target)
        except FileExistsError as error:
            raise ConflictError(
                f"another writer committed manifest {manifest['manifest_id']}"
            ) from error
        self._apply(manifest, self.sequence + 1)
        self.sequence += 1
        self.head_sha256 = hashlib.sha256(data).hexdigest()

    def _copy(self):
        other = ArchiveLog(self.fs, self.dataset, self.run_id)
        other.sequence, other.head_sha256 = self.sequence, self.head_sha256
        other.starts, other.ends = dict(self.starts), dict(self.ends)
        other.epochs, other.files = dict(self.epochs), []
        return other


def _merge_ranges(files):
    """Join per-file ranges into one contiguous range per key."""
    found: dict[Key, list] = {}
    for item in files:
        total = 0
        for part in item["ranges"]:
            first, last = part["start_offset"], part["end_offset"]
            key = Key(item["topic"], part["topic_epoch"], part["partition"])
            found.setdefault(key, []).append((first, last))
            total += last - first + 1
        if total != item["record_count"]:
            raise CorruptArchiveError(f"{item['path']}: record count contradicts its ranges")
    merged = []
    for key, parts in sorted(found.items()):
        parts.sort()
        for (_, end), (start, _) in zip(parts, parts[1:]):
            if start != end + 1:
                raise CorruptArchiveError(f"files for {key} overlap or leave a hole")
        merged.append((key, parts[0][0], parts[-1][1]))
    return merged


def archive_batch(log, observed, epochs, captured_at, write_staged):
    """Run one batch through the commit protocol; return the committed ranges.

    ``write_staged(staging_path, ranges)`` writes exactly those records to closed
    files and returns one ``{path, sha256, topic, record_count, ranges}`` per file.
    """
    ranges = log.plan(observed, epochs)
    if not ranges:
        return {}
    attempt = uuid.uuid4().hex
    staging = f"{log.staging_dir}/{attempt}"
    files = []
    for number, item in enumerate(write_staged(staging, ranges)):
        target = (
            f"{log.raw_dir}/{item['topic']}/date={captured_at:%Y-%m-%d}/"
            f"{attempt}-{number:04d}.parquet"
        )
        log.fs.move(item["path"], target)
        files.append({**item, "path": target})
    log.commit(ranges, files)
    log.fs.remove_tree(staging)
    return ranges


def verify(log, through=None):
    """Load the chain into ``log`` and check every committed file."""
    report = {"errors": [], "orphan_files": [], "manifest_id": None, "files": 0, "records": 0}
    try:
        log.load(through)
    except CorruptArchiveError as error:
        report["errors"].append(str(error))
        return report
    for item in log.files:
        if not log.fs.exists(item["path"]):
            report["errors"].append(f"missing file {item['path']}")
        elif log.fs.sha256(item["path"]) != item["sha256"]:
            report["errors"].append(f"checksum mismatch {item['path']}")
    committed = {item["path"] for item in log.files}
    if through is None:  # against an older manifest, newer files would look like orphans
        report["orphan_files"] = [
            p
            for p in log.fs.list_files(log.raw_dir)
            if p.endswith(".parquet") and p not in committed
        ]
    report.update(
        manifest_id=log.manifest_id,
        files=len(log.files),
        records=sum(item["record_count"] for item in log.files),
    )
    return report


def cutoff_document(log, through=None):
    """Frozen interface A: what batch processing may read, checked before release."""
    errors = verify(log, through)["errors"]
    if errors:
        raise CorruptArchiveError("; ".join(errors))
    if not log.files:
        raise ArchiveError("nothing has been archived yet")
    return {
        "schema_version": SCHEMA_VERSION,
        "dataset": log.dataset,
        "run_id": log.run_id,
        "manifest_id": log.manifest_id,
        "manifest_sha256": log.head_sha256,
        "cutoff": log.cutoff(),
        "files": [
            {field: item[field] for field in ("path", "sha256", "record_count", "topic")}
            for item in log.files
        ],
    }


# --- Spark -------------------------------------------------------------------


def archive_rows(batch, dataset, run_id, epochs, captured_at):
    """Kafka columns -> interface B, without interpreting any bytes."""
    from pyspark.sql import functions as F

    epoch = F.create_map(*[F.lit(v) for pair in sorted(epochs.items()) for v in pair])
    no_headers = F.array().cast("array<struct<key:string,value:binary>>")
    return batch.select(
        F.lit(dataset).alias("dataset"),
        F.lit(run_id).alias("run_id"),
        "topic",
        epoch[F.col("topic")].alias("topic_epoch"),
        "partition",
        "offset",
        "key",
        "value",
        F.coalesce("headers", no_headers).alias("headers"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.lit(captured_at).cast("timestamp").alias("captured_at"),
        F.sha2("value", 256).alias("value_sha256"),
    )


def offset_summary(frame, *extra):
    from pyspark.sql import functions as F

    rows = frame.groupBy(*extra, "topic", "partition").agg(
        F.min("offset").alias("first_offset"),
        F.max("offset").alias("last_offset"),
        F.count("*").alias("record_count"),
        F.countDistinct("offset").alias("distinct_count"),
    )
    result = [row.asDict() for row in rows.collect()]  # one row per partition or file
    if any(row["record_count"] != row["distinct_count"] for row in result):
        raise ArchiveError("one batch contains the same Kafka offset twice")
    return result


def staged_writer(batch, log, epochs, captured_at):
    """Executor-side Parquet writes; the driver only sees file names and summaries."""
    from pyspark.sql import functions as F

    spark = batch.sparkSession

    def write(staging, ranges):
        rows = archive_rows(batch, log.dataset, log.run_id, epochs, captured_at)
        files = []
        for topic in sorted({key.topic for key in ranges}):
            wanted = F.lit(False)
            for key, (first, last) in ranges.items():
                if key.topic == topic:
                    wanted |= (F.col("partition") == key.partition) & F.col("offset").between(
                        first, last
                    )
            directory = f"{staging}/{topic}"
            url = log.fs.url(directory)
            (
                rows.where((F.col("topic") == topic) & wanted)
                .coalesce(1)  # one file per topic and batch keeps HDFS file counts sane
                .sortWithinPartitions("partition", "offset")
                .write.parquet(url)
            )
            # Read back what was really closed, hashing on executors.
            name = F.element_at(F.split(F.input_file_name(), "/"), -1).alias("name")
            hashes = {
                row["name"]: row["sha256"]
                for row in spark.read.format("binaryFile")
                .option("pathGlobFilter", "*.parquet")
                .load(url)
                .select(
                    F.element_at(F.split("path", "/"), -1).alias("name"),
                    F.sha2("content", 256).alias("sha256"),
                )
                .collect()
            }
            parts: dict[str, list] = {}
            for part in offset_summary(spark.read.parquet(url), name):
                if part["record_count"] != part["last_offset"] - part["first_offset"] + 1:
                    raise ArchiveError(f"{part['name']} does not hold a contiguous range")
                parts.setdefault(part["name"], []).append(part)
            for file_name in sorted(parts):
                files.append(
                    {
                        "path": f"{directory}/{file_name}",
                        "sha256": hashes[file_name],
                        "topic": topic,
                        "record_count": sum(p["record_count"] for p in parts[file_name]),
                        "ranges": [
                            {
                                "topic_epoch": epochs[topic],
                                "partition": p["partition"],
                                "start_offset": p["first_offset"],
                                "end_offset": p["last_offset"],
                            }
                            for p in sorted(parts[file_name], key=lambda p: p["partition"])
                        ],
                    }
                )
        return files

    return write


def write_batch(batch, batch_id, *, log, epochs, current_epochs):
    """foreachBatch callback."""
    if current_epochs() != epochs:
        raise ArchiveError("a topic was recreated while archiving; restart the archiver")
    batch.persist()
    try:
        captured_at = datetime.now(UTC)
        archive_batch(
            log,
            offset_summary(batch),
            epochs,
            captured_at,
            staged_writer(batch, log, epochs, captured_at),
        )
    finally:
        batch.unpersist()


def read_archive(spark, root, cutoff):
    """Committed records of a cutoff document, one row per broker coordinate."""
    from pyspark.sql import functions as F

    fs = open_filesystem(root)
    rows = spark.read.parquet(*[fs.url(item["path"]) for item in cutoff["files"]])
    wanted = F.lit(False)
    for item in cutoff["cutoff"]:
        wanted |= (
            (F.col("topic") == item["topic"])
            & (F.col("topic_epoch") == item["topic_epoch"])
            & (F.col("partition") == item["partition"])
            & F.col("offset").between(item["start_offset"], item["end_offset"])
        )
    return rows.where(wanted).dropDuplicates(
        ["dataset", "run_id", "topic", "topic_epoch", "partition", "offset"]
    )


def kafka_topics(spark, servers, topics, gap_epochs=None):
    """Broker topic IDs and earliest offsets, as ``ArchiveLog.starting_offsets`` wants."""
    admin_api = spark._jvm.org.apache.kafka.clients.admin
    properties = spark._jvm.java.util.Properties()
    properties.put("bootstrap.servers", servers)
    admin = admin_api.AdminClient.create(properties)
    try:
        described = admin.describeTopics(list(topics)).allTopicNames().get()
        result = {}
        for topic in topics:
            epoch = described[topic].topicId().toString()
            if gap_epochs and topic in gap_epochs:
                epoch += "+" + gap_epochs[topic]
            request = spark._jvm.java.util.HashMap()
            for info in described[topic].partitions():
                request.put(
                    spark._jvm.org.apache.kafka.common.TopicPartition(topic, info.partition()),
                    admin_api.OffsetSpec.earliest(),
                )
            offsets = admin.listOffsets(request).all().get()
            result[topic] = {
                "epoch": epoch,
                "partitions": {p.partition(): offsets[p].offset() for p in offsets},
            }
        return result
    finally:
        admin.close()


def checkpoint_path(root, dataset, run_id, epochs):
    """A changed topic set or epoch must not reuse old Spark offsets."""
    digest = hashlib.sha256(canonical_json(epochs).encode()).hexdigest()[:12]
    return f"{root.rstrip('/')}/checkpoints/archive/{dataset}/{run_id}/v1-{digest}"


def run_archive(
    spark, *, root, dataset, run_id, topics, bootstrap_servers, gap_epochs=None,
    trigger_seconds=60, max_offsets_per_trigger=20000, available_now=False,
):  # fmt: skip
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")

    def current():
        return kafka_topics(spark, bootstrap_servers, topics, gap_epochs)

    metadata = current()
    epochs = {topic: info["epoch"] for topic, info in metadata.items()}
    log = ArchiveLog(open_filesystem(root), dataset, run_id).load()
    starts = log.starting_offsets(metadata)
    log.claim(starts)
    starting: dict[str, dict] = {}
    for key, offset in starts.items():
        starting.setdefault(key.topic, {})[str(key.partition)] = offset
    failures = []

    def on_batch(batch, batch_id):
        try:
            write_batch(
                batch, batch_id, log=log, epochs=epochs,
                current_epochs=lambda: {t: i["epoch"] for t, i in current().items()},
            )  # fmt: skip
        except ArchiveError as error:
            failures.append(error)
            raise

    checkpoint = checkpoint_path(root, dataset, run_id, epochs)
    writer = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", ",".join(topics))
        .option("startingOffsets", json.dumps(starting))
        .option("failOnDataLoss", "true")
        .option("includeHeaders", "true")
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .load()
        .writeStream.queryName(f"archive-{dataset}-{run_id}")
        .option("checkpointLocation", checkpoint)
        .foreachBatch(on_batch)
    )
    writer = (
        writer.trigger(availableNow=True)
        if available_now
        else writer.trigger(processingTime=f"{trigger_seconds} seconds")
    )
    query = writer.start()
    try:
        query.awaitTermination()
    except Exception:
        if failures:  # surface the archive reason rather than Spark's wrapper
            raise failures[0] from None
        raise
    finally:
        if query.isActive:
            query.stop()
    return log


# --- CLI ---------------------------------------------------------------------


def _gap_epoch(value):
    topic, separator, label = value.partition("=")
    if not separator or not _SAFE_NAME.fullmatch(label):
        raise argparse.ArgumentTypeError("expected TOPIC=LABEL")
    return topic, label


def parser():
    result = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = result.add_subparsers(dest="command", required=True)
    for name, text in (
        ("run", "archive Kafka records"),
        ("verify", "check the manifest chain and every committed file"),
        ("cutoff", "write the verified cutoff document for batch processing"),
    ):
        command = commands.add_parser(name, help=text)
        command.add_argument("--root", required=True, help="local path or hdfs:// URL")
        command.add_argument("--dataset", required=True, choices=sorted(DATASET_TOPICS))
        command.add_argument("--run-id", help='required for experiments; always "live" for live')
        if name == "cutoff":
            command.add_argument("--output", required=True, help="local file to write")
            command.add_argument("--manifest-id", help="freeze an older manifest")
        if name == "run":
            command.add_argument(
                "--bootstrap-servers",
                default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            )
            command.add_argument("--topics", help="comma-separated subset of the dataset's topics")
            command.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[2]"))
            command.add_argument("--trigger-seconds", type=int, default=60)
            command.add_argument("--max-offsets-per-trigger", type=int, default=20000)
            command.add_argument("--available-now", action="store_true", help="drain and exit")
            command.add_argument(
                "--gap-epoch", type=_gap_epoch, action="append", default=[],
                metavar="TOPIC=LABEL",
                help="acknowledge lost records: continue this topic as a new, separate epoch",
            )  # fmt: skip
    return result


def _run(args, run_id):
    allowed = DATASET_TOPICS[args.dataset]
    topics = tuple(args.topics.split(",")) if args.topics else allowed
    if len(set(topics)) != len(topics) or not set(topics) <= set(allowed):
        raise ValueError(f"{args.dataset} topics must be a subset of {', '.join(allowed)}")
    if args.trigger_seconds < 1 or args.max_offsets_per_trigger < 1:
        raise ValueError("trigger-seconds and max-offsets-per-trigger must be positive")
    if not set(dict(args.gap_epoch)) <= set(topics):
        raise ValueError("--gap-epoch names a topic that is not being archived")
    root = args.root if "://" in args.root else str(Path(args.root).resolve())

    from pyspark.sql import SparkSession

    from streaming.spark import KAFKA_PACKAGE

    builder = (
        SparkSession.builder.appName(f"archive-{args.dataset}-{run_id}")
        .master(args.master)
        .config("spark.speculation", "false")
        .config("spark.sql.shuffle.partitions", "4")  # only small offset summaries shuffle
    )
    package = os.getenv("SPARK_KAFKA_PACKAGE", KAFKA_PACKAGE)
    if package:
        builder = builder.config("spark.jars.packages", package)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_archive(
            spark,
            root=root,
            dataset=args.dataset,
            run_id=run_id,
            topics=topics,
            bootstrap_servers=args.bootstrap_servers,
            gap_epochs=dict(args.gap_epoch),
            trigger_seconds=args.trigger_seconds,
            max_offsets_per_trigger=args.max_offsets_per_trigger,
            available_now=args.available_now,
        )
    finally:
        spark.stop()
    return 0


def main(argv=None):
    cli = parser()
    args = cli.parse_args(argv)
    run_id = args.run_id or ("live" if args.dataset == "live" else None)
    if run_id is None:
        cli.error("--run-id is required for experiment data")
    try:
        ArchiveLog(None, args.dataset, run_id)  # validate the namespace before any I/O
        if args.command == "run":
            return _run(args, run_id)
        log = ArchiveLog(open_filesystem(args.root), args.dataset, run_id)
        if args.command == "verify":
            report = verify(log)
            print(json.dumps(report, indent=2))
            return CorruptArchiveError.exit_code if report["errors"] else 0
        document = cutoff_document(log, args.manifest_id)
        output = Path(args.output)
        staged = output.with_name(output.name + ".tmp")
        staged.write_text(canonical_json(document) + "\n", encoding="utf-8")
        staged.replace(output)
        return 0
    except (ArchiveError, ValueError) as error:
        print(f"archive: {error}", file=sys.stderr)
        return getattr(error, "exit_code", 2)


if __name__ == "__main__":
    raise SystemExit(main())
