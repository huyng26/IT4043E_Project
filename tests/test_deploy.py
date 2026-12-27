"""Static checks of deploy/: exposure, pinning, capacity and one-time init scripts.

These read the files only. They do not prove that anything runs on a cluster.
"""

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import urlsplit

from streaming.archive import DATASET_TOPICS
from streaming.archive import parser as archive_parser

DEPLOY = Path(__file__).resolve().parents[1] / "deploy"
K3S = DEPLOY / "k3s"
CONFIG = K3S / "config"
MONITORING = K3S / "monitoring"
SINGLE_NODE = DEPLOY / "local" / "single-node"
SCRIPTS = K3S / "scripts"
# The permanent stack and the on-demand jobs. The optional monitoring kustomization and the
# single-node overlay have their own tests below: they are applied separately and are not bound
# by the permanent stack's rules (for example node-exporter must read the host).
MANIFESTS = sorted(
    p
    for p in K3S.rglob("*.yaml")
    if p.parent != CONFIG and MONITORING not in p.parents
)
BASH = shutil.which("bash")
# docs/deployment.md "Initial cluster resource envelope": cluster-wide headroom left after
# the listed workload groups, including the Spark History Server (0.05 vCPU, 0.5/0.75 GiB).
HEADROOM = {"cpu": 1.55, "memory_request": 12.5, "memory_limit": 4.75}


def spark_conf(name):
    lines = (CONFIG / name).read_text().splitlines()
    return dict(line.split(None, 1) for line in lines if line and not line.startswith("#"))


def hadoop_conf(name):
    root = ET.parse(CONFIG / name).getroot()
    return {p.findtext("name"): p.findtext("value") for p in root.iter("property")}


class TextTests(unittest.TestCase):
    """Standard library only, so these also run in CI without PyYAML."""

    def test_nothing_is_exposed_outside_the_cluster(self):
        forbidden = re.compile(
            r"NodePort|LoadBalancer|externalIPs|hostPort|hostNetwork|hostPath|kind:\s*Ingress\b"
            r"|privileged:\s*true"
        )
        for path in MANIFESTS:
            found = forbidden.findall(path.read_text())
            self.assertFalse(found, f"{path.name}: {found}")
        self.assertIn("kind: NetworkPolicy", (K3S / "network-policy.yaml").read_text())

    def test_images_are_pinned(self):
        seen = set()
        for path in MANIFESTS:
            seen |= set(re.findall(r"^\s*image:\s*(\S+)", path.read_text(), re.M))
        self.assertTrue(seen)
        for image in seen:
            self.assertRegex(
                image,
                r"^(urban-air-quality-[a-z0-9-]+:local|[a-z0-9./-]+:v?\d[\w.]*@sha256:[0-9a-f]{64})$",
            )

    def test_no_secret_values_are_stored(self):
        for path in MANIFESTS:
            self.assertNotRegex(path.read_text(), r"(?m)^kind:\s*Secret\b|secretGenerator")
        for path in (K3S / "secrets").iterdir():
            self.assertTrue(path.name.endswith(".env.example"), path.name)
            for line in path.read_text().splitlines():
                name, _, value = line.partition("=")
                if "PASSWORD" in name or "KEY" in name:
                    self.assertEqual(value, "", f"{path.name}: {name}")
                if name == "MONGO_URI":
                    self.assertRegex(value, r"://\w+:<\w+>@")

    def test_hdfs_keeps_two_replicas_everywhere(self):
        self.assertEqual(hadoop_conf("hdfs-site.xml")["dfs.replication"], "2")
        for name in ("spark-cluster.conf", "spark-local.conf"):  # clients choose, default 3
            self.assertEqual(spark_conf(name)["spark.hadoop.dfs.replication"], "2")

    def test_speed_job_really_uses_two_executor_pods(self):
        conf = spark_conf("spark-cluster.conf")
        self.assertTrue(conf["spark.master"].startswith("k8s://"))
        self.assertGreaterEqual(int(conf["spark.executor.instances"]), 2)
        template = (CONFIG / "executor-template.yaml").read_text()
        self.assertIn("topologyKey: kubernetes.io/hostname", template)
        self.assertIn("whenUnsatisfiable: DoNotSchedule", template)

    def test_kustomization_lists_every_manifest(self):
        listed = re.findall(r"^  - ([\w-]+\.yaml)$", (K3S / "kustomization.yaml").read_text(), re.M)
        present = [p.name for p in K3S.glob("*.yaml") if p.name != "kustomization.yaml"]
        self.assertCountEqual(listed, present)


@unittest.skipUnless(BASH, "needs bash")
class ScriptTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name)
        self.calls = self.dir / "calls"

    def stub(self, name, exit_code=0):
        """Put a command on PATH that records its arguments, one per line."""
        bin_dir = self.dir / "bin"
        bin_dir.mkdir(exist_ok=True)
        path = bin_dir / name
        path.write_text(
            f'#!{BASH}\nprintf "%s\\n" "$@" "--end--" >> "{self.calls}"\nexit {exit_code}\n'
        )
        path.chmod(0o755)
        return path

    def run_script(self, path, *args, **env):
        environment = {"PATH": f"{self.dir / 'bin'}:{os.environ['PATH']}", **env}
        return subprocess.run(
            [BASH, str(path), *args], env=environment, capture_output=True, text=True, timeout=30
        )

    def recorded(self):
        text = self.calls.read_text() if self.calls.exists() else ""
        return [call.strip("\n").split("\n") for call in text.split("--end--") if call.strip()]

    def test_scripts_parse(self):
        scripts = list(DEPLOY.rglob("*.sh"))
        self.assertGreaterEqual(len(scripts), 5)
        for path in scripts:
            subprocess.run([BASH, "-n", str(path)], check=True)

    def format(self, **env):
        self.stub("hdfs")
        return self.run_script(
            CONFIG / "format-namenode.sh", NAME_DIR=str(self.dir / "name"), **env
        )

    def test_formatted_namenode_is_never_reformatted(self):
        version = self.dir / "name" / "current" / "VERSION"
        version.parent.mkdir(parents=True)
        version.write_text("namespaceID=1")
        done = self.format(HDFS_ALLOW_FORMAT="true")
        self.assertEqual((done.returncode, self.recorded()), (0, []))

    def test_unrecognized_content_is_never_formatted(self):
        (self.dir / "name").mkdir()
        (self.dir / "name" / "fsimage").write_text("?")
        self.assertNotEqual(self.format(HDFS_ALLOW_FORMAT="true").returncode, 0)
        self.assertEqual(self.recorded(), [])

    def test_empty_directory_needs_explicit_permission(self):
        (self.dir / "name").mkdir()
        self.assertNotEqual(self.format().returncode, 0)
        self.assertEqual(self.recorded(), [])
        self.assertEqual(self.format(HDFS_ALLOW_FORMAT="true").returncode, 0)
        self.assertEqual(self.recorded(), [["namenode", "-format", "-nonInteractive"]])

    def test_every_archived_topic_is_created_once_with_bounded_retention(self):
        tool = self.stub("topics")
        done = self.run_script(CONFIG / "create-topics.sh", KAFKA_TOPICS_TOOL=str(tool))
        self.assertEqual(done.returncode, 0, done.stderr)
        creations = [c for c in self.recorded() if "--create" in c]
        topics = [c[c.index("--topic") + 1] for c in creations]
        self.assertCountEqual(topics, [t for group in DATASET_TOPICS.values() for t in group])
        capacity = 0
        for call in creations:
            self.assertIn("--if-not-exists", call)
            config = dict(a.split("=") for a in call if a.startswith(("retention", "segment")))
            self.assertGreaterEqual(int(config["retention.ms"]), 7 * 86400 * 1000)
            capacity += int(call[call.index("--partitions") + 1]) * (
                int(config["retention.bytes"]) + int(config["segment.bytes"])
            )
        self.assertLessEqual(capacity, 25 * 2**30, "retention exceeds the Kafka volume")

    def test_executor_entrypoint_matches_what_spark_passes(self):
        self.stub("tini")
        env = {
            "SPARK_HOME": "/opt/spark", "SPARK_EXECUTOR_MEMORY": "2g", "SPARK_EXECUTOR_ID": "1",
            "SPARK_DRIVER_URL": "spark://d:7078", "SPARK_EXECUTOR_CORES": "1",
            "SPARK_APPLICATION_ID": "app", "SPARK_EXECUTOR_POD_IP": "10.0.0.1",
            "SPARK_RESOURCE_PROFILE_ID": "0", "SPARK_EXECUTOR_POD_NAME": "pod",
            "SPARK_JAVA_OPT_0": "-Da=b c", "SPARK_JAVA_OPT_1": "-Dd=e",
        }  # fmt: skip
        done = self.run_script(DEPLOY / "docker" / "spark-entrypoint.sh", "executor", **env)
        self.assertEqual(done.returncode, 0, done.stderr)
        (call,) = self.recorded()
        self.assertEqual(call[2:7], ["java", "-Da=b c", "-Dd=e", "-Xms2g", "-Xmx2g"])
        self.assertIn("org.apache.spark.scheduler.cluster.k8s.KubernetesExecutorBackend", call)
        self.assertEqual(call[call.index("--podName") + 1], "pod")


CPU = {"m": 0.001}
MEMORY = {"Mi": 1 / 1024, "Gi": 1}


def amount(value, units):
    for suffix, factor in units.items():
        if str(value).endswith(suffix):
            return float(str(value)[: -len(suffix)]) * factor
    return float(value)


@unittest.skipUnless(importlib.util.find_spec("yaml"), "needs PyYAML: pip install '.[deploy]'")
class ManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import yaml

        cls.objects = [
            item
            for path in MANIFESTS
            if path.name != "kustomization.yaml"
            for item in yaml.safe_load_all(path.read_text())
        ]
        cls.workloads = {
            o["metadata"]["name"]: o
            for o in cls.objects
            if o["kind"] in ("Deployment", "StatefulSet", "Job")
        }
        cls.kustomizations = [
            yaml.safe_load(p.read_text()) for p in K3S.rglob("kustomization.yaml")
        ]

    def kind(self, kind):
        return [o for o in self.objects if o["kind"] == kind]

    def pod(self, name):
        return self.workloads[name]["spec"]["template"]["spec"]

    @staticmethod
    def containers(pod):
        return pod.get("initContainers", []) + pod["containers"]

    def requests(self, name):
        total_cpu = total_memory = limit = 0
        for container in self.pod(name)["containers"]:
            resources = container["resources"]
            total_cpu += amount(resources["requests"]["cpu"], CPU)
            total_memory += amount(resources["requests"]["memory"], MEMORY)
            limit += amount(resources["limits"]["memory"], MEMORY)
        return total_cpu, total_memory, limit

    def test_every_container_is_bounded_and_unprivileged(self):
        for name in self.workloads:
            pod = self.pod(name)
            self.assertIs(pod["enableServiceLinks"], False, name)
            # ml-retrain: spark-driver rights plus pausing spark-speed (jobs/ml/retrain-rbac.yaml).
            self.assertIn(pod["serviceAccountName"], ("app", "spark-driver", "ml-retrain"), name)
            for container in self.containers(pod):
                self.assertTrue(container["resources"]["requests"]["cpu"], name)
                self.assertTrue(container["resources"]["limits"]["memory"], name)
                self.assertIs(
                    container["securityContext"]["allowPrivilegeEscalation"], False, name
                )
                if container["image"].endswith(":local"):  # never fall back to a registry
                    self.assertEqual(container["imagePullPolicy"], "Never", name)

    def test_long_running_workloads_have_readiness_checks(self):
        for name, workload in self.workloads.items():
            if workload["kind"] != "Job":
                for container in self.pod(name)["containers"]:
                    self.assertIn("readinessProbe", container, name)

    def test_resource_envelope_of_the_deployment_plan(self):
        groups = {  # workload group: (CPU request, memory request, memory limit) in docs
            ("kafka",): (0.5, 1, 2),
            ("mongodb",): (0.5, 2, 3),
            ("hdfs-namenode", "hdfs-datanode"): (0.6, 2.5, 4.06),
            ("collector", "api", "dashboard"): (0.4, 1, 1.5),
            ("spark-speed",): (0.3, 1, 1.5),
            ("archiver",): (0.6, 1.5, 2.5),
            ("spark-history",): (0.05, 0.5, 0.75),
            ("quality-batch",): (0.3, 1, 1.5),
        }
        for names, budget in groups.items():
            totals = [0.0, 0.0, 0.0]
            for name in names:
                copies = 2 if name == "hdfs-datanode" else 1
                for index, value in enumerate(self.requests(name)):
                    totals[index] += value * copies
            for value, allowed in zip(totals, budget):
                self.assertLessEqual(round(value, 3), allowed, names)

    def test_worst_case_placement_fits_one_node(self):
        conf = spark_conf("spark-cluster.conf")
        executor_memory = sum(
            float(conf[k].rstrip("g"))
            for k in ("spark.executor.memory", "spark.executor.memoryOverhead")
        )
        executor_cpu = float(conf["spark.kubernetes.executor.request.cores"])
        floating = ["spark-speed", "archiver", "collector", "api", "dashboard", "spark-history"]
        for pinned in (["kafka", "hdfs-namenode"], ["mongodb"]):
            names = [*pinned, "hdfs-datanode", *floating]  # every floating pod lands here
            cpu = executor_cpu + sum(self.requests(n)[0] for n in names)
            limit = executor_memory + sum(self.requests(n)[2] for n in names)
            self.assertLessEqual(cpu, 4 - 0.75, pinned)
            self.assertLessEqual(limit, 16 - 2, pinned)

    def test_every_claim_has_its_own_retained_volume(self):
        expected = {
            f"{template['metadata']['name']}-{name}-{index}": template["spec"]
            for name, workload in self.workloads.items()
            for template in workload["spec"].get("volumeClaimTemplates", [])
            for index in range(workload["spec"]["replicas"])
        }
        volumes = {v["spec"]["claimRef"]["name"]: v["spec"] for v in self.kind("PersistentVolume")}
        self.assertEqual(set(volumes), set(expected))
        nodes = {}
        for claim, volume in volumes.items():
            self.assertEqual(volume["persistentVolumeReclaimPolicy"], "Retain")
            self.assertEqual(
                volume["capacity"]["storage"], expected[claim]["resources"]["requests"]["storage"]
            )
            terms = volume["nodeAffinity"]["required"]["nodeSelectorTerms"]
            nodes[claim] = terms[0]["matchExpressions"][0]["values"][0]
        self.assertNotEqual(nodes["data-hdfs-datanode-0"], nodes["data-hdfs-datanode-1"])
        for node in "ab":  # at least 25% of a 128-GiB disk stays free
            used = sum(
                amount(v["capacity"]["storage"], MEMORY)
                for c, v in volumes.items()
                if nodes[c] == node
            )
            self.assertLessEqual(used, 128 * 0.75)

    def test_datanodes_never_share_a_node(self):
        rules = self.pod("hdfs-datanode")["affinity"]["podAntiAffinity"]
        (rule,) = rules["requiredDuringSchedulingIgnoredDuringExecution"]
        self.assertEqual(rule["topologyKey"], "kubernetes.io/hostname")
        self.assertEqual(
            rule["labelSelector"]["matchLabels"],
            self.workloads["hdfs-datanode"]["spec"]["template"]["metadata"]["labels"],
        )

    def test_services_select_existing_pods(self):
        labels = [
            w["spec"]["template"].get("metadata", {}).get("labels", {})
            for w in self.workloads.values()
        ]
        for service in self.kind("Service"):
            self.assertIn(service["spec"]["selector"], labels)
            self.assertIn(service["spec"].get("type", "ClusterIP"), ("ClusterIP",))

    def test_referenced_configuration_exists(self):
        config_maps = {
            g["name"] for k in self.kustomizations for g in k.get("configMapGenerator", [])
        }
        secrets = {p.name.removesuffix(".env.example") for p in (K3S / "secrets").iterdir()}
        for name in self.workloads:
            pod = self.pod(name)
            for volume in pod.get("volumes", []):
                # An optional ConfigMap (e.g. quality-reports) is created by the operator
                # outside kustomize; the pod still starts without it.
                if "configMap" in volume and not volume["configMap"].get("optional"):
                    self.assertIn(volume["configMap"]["name"], config_maps, name)
            for container in self.containers(pod):
                for source in container.get("envFrom", []):
                    if "configMapRef" in source:
                        self.assertIn(source["configMapRef"]["name"], config_maps, name)
                    else:
                        self.assertIn(source["secretRef"]["name"], secrets, name)

    def test_credentials_go_only_where_they_are_needed(self):
        holders = {}
        for name in self.workloads:
            for container in self.containers(self.pod(name)):
                for source in container.get("envFrom", []):
                    if "secretRef" in source:
                        holders.setdefault(source["secretRef"]["name"], set()).add(name)
        self.assertEqual(holders["mongo-admin"], {"mongodb"})
        self.assertEqual(holders["mongo-reader"], {"api", "station-graph"})
        self.assertEqual(holders["openaq"], {"collector"})
        for role in self.kind("Role"):
            for rule in role["rules"]:
                self.assertFalse({"secrets", "*"} & set(rule["resources"]))
                self.assertNotIn("*", rule["verbs"])

    def test_single_writer_workloads_never_overlap(self):
        for name in ("spark-speed", "archiver", "collector"):
            spec = self.workloads[name]["spec"]
            self.assertEqual(spec["strategy"]["type"], "Recreate", name)
            self.assertLessEqual(spec["replicas"], 1, name)
        # Two crawlers would share one API quota, so none starts by default.
        self.assertEqual(self.workloads["collector"]["spec"]["replicas"], 0)

    def test_archive_commands_match_the_cli(self):
        params = {"$(ARCHIVE_ROOT)": "hdfs://n:8020/x", "$(DATASET)": "live"}
        found = 0
        for name in self.workloads:
            for container in self.containers(self.pod(name)):
                args = container.get("args", [])
                if "streaming.archive" in args:
                    text = [a for a in args[args.index("streaming.archive") + 1 :]]
                    for token, value in params.items():
                        text = [a.replace(token, value) for a in text]
                    archive_parser().parse_args(text)
                    found += 1
        self.assertEqual(found, 3)


class InfrastructureTextTests(unittest.TestCase):
    """Images, scripts and configuration that never run in unit tests, checked as text."""

    def read(self, path):
        return (DEPLOY.parent / path).read_text()

    def test_image_contract_is_pinned_in_the_dockerfiles(self):
        base = self.read("Dockerfile.spark")
        for pin in ("pyspark==3.5.8", "numpy==1.26.4", "pandas==2.2.3", "pyarrow==17.0.0"):
            self.assertIn(pin, base)
        self.assertIn("GRAPHFRAMES_VERSION=0.8.3-spark3.5-s_2.12", base)
        self.assertRegex(base, r"GRAPHFRAMES_SHA256=[0-9a-f]{64}")
        self.assertIn("sha256sum -c", base)
        self.assertIn("https://repos.spark-packages.org/graphframes/graphframes/", base)
        # import graphframes works on driver and executors without --packages
        self.assertRegex(base, r"ENV PYTHONPATH=/app:\S*graphframes-\$\{GRAPHFRAMES_VERSION\}\.jar")
        self.assertIn(".[streaming,ml,bench]", base)
        cluster = self.read("deploy/docker/Dockerfile.spark-k8s")
        self.assertIn("/usr/local/lib/graphframes/graphframes-*.jar", cluster)
        self.assertIn("/opt/spark/jars/", cluster)
        self.assertNotIn(":latest", base + cluster)

    def test_spark_image_context_is_an_allowlist_that_tolerates_missing_packages(self):
        lines = self.read("Dockerfile.spark.dockerignore").splitlines()
        self.assertEqual(lines[1], "*")
        allowed = {line[1:] for line in lines if line.startswith("!")}
        self.assertTrue(
            {"pyproject.toml", "models.py", "collectors", "database", "streaming"} <= allowed
        )
        self.assertTrue({"ml", "bench", "graph"} <= allowed)  # copied only when they exist
        self.assertIn("COPY . ./", self.read("Dockerfile.spark"))

    def test_test_image_matches_the_contract(self):
        text = self.read("deploy/docker/Dockerfile.spark-test")
        for pin in ("numpy==1.26.4", "pandas==2.2.3", "pyarrow==17.0.0", "pyyaml"):
            self.assertIn(pin, text)
        self.assertIn("graphframes:graphframes:0.8.3-spark3.5-s_2.12", text)

    def test_every_local_image_in_the_manifests_is_built_by_the_build_script(self):
        used = set()
        for path in MANIFESTS + sorted(MONITORING.glob("*.yaml")):
            used |= set(re.findall(r"image:\s*(urban-air-quality-[a-z0-9-]+:local)", path.read_text()))
        script = self.read("deploy/vm/build-images.sh")
        for image in used:
            self.assertIn(image, script)

    def test_hdfs_layout_is_created_once_and_events_are_logged_to_it(self):
        script = (CONFIG / "init-hdfs.sh").read_text()
        for name in (
            "spark-events", "features", "models", "context", "bench", "graph",
            "diagnostics", "checkpoints", "checkpoints/speed", "checkpoints/diagnostics",
        ):
            self.assertRegex(script, rf"\b{re.escape(name)}\b")
        self.assertIn("hdfs dfs -mkdir -p", script)
        history = (K3S / "spark-history.yaml").read_text()
        for name in ("spark-cluster.conf", "spark-local.conf"):
            conf = spark_conf(name)
            self.assertEqual(conf["spark.eventLog.enabled"], "true", name)
            self.assertEqual(conf["spark.eventLog.compress"], "true", name)
            self.assertEqual(
                conf["spark.eventLog.dir"], "hdfs://hdfs-namenode:8020/urban-air/spark-events", name
            )
        self.assertIn(
            "-Dspark.history.fs.logDirectory=" + spark_conf("spark-cluster.conf")["spark.eventLog.dir"],
            history,
        )
        self.assertEqual(spark_conf("spark-cluster.conf")["spark.ui.prometheus.enabled"], "true")

    def test_azure_and_vm_scripts_keep_secrets_off_the_command_line(self):
        bootstrap = (DEPLOY / "vm" / "bootstrap-node.sh").read_text()
        self.assertIn("--token-file", bootstrap)
        self.assertNotRegex(bootstrap, r"K3S_TOKEN=|--token\s+\S")
        self.assertIn("v1.34.13+k3s1", bootstrap)
        self.assertIn("nofail", bootstrap)
        self.assertIn("wipefs --no-act", bootstrap)  # format only a disk without any signature
        self.assertIn("blkid -o value -s TYPE", bootstrap)

    def test_bootstrap_creates_the_directories_the_volumes_use(self):
        bootstrap = (DEPLOY / "vm" / "bootstrap-node.sh").read_text()
        storage = (K3S / "storage.yaml").read_text()
        for directory in set(re.findall(r"path: /data/urban-air/([\w-]+)", storage)):
            self.assertIn(directory, bootstrap)

    def test_archive_and_speed_health_use_the_real_frontier_files(self):
        library = (SCRIPTS / "cluster-lib.sh").read_text()
        self.assertIn("archive-manifests", library)
        self.assertIn("/commits", library)
        self.assertIn("/offsets/", library)
        self.assertIn("STREAMING_CHECKPOINT_LOCATION", library)
        health = (SCRIPTS / "check-health.sh").read_text()
        for needle in ("pod not ready", "archive lag", "DISK_MAX_PCT", "growing", "dirty keys"):
            self.assertIn(needle, health)
        evidence = (SCRIPTS / "collect-evidence.sh").read_text()
        for needle in (
            "kubectl get nodes,pods -A -o wide", "kubectl top nodes", "spark-role=executor",
            "kafka-consumer-groups.sh", "dfsadmin -report", "hdfs fsck", "streaming.archive verify",
            "spark-history", "data/outputs/evidence",
        ):  # fmt: skip
            self.assertIn(needle, evidence)
        code = "\n".join(line for line in evidence.splitlines() if not line.lstrip().startswith("#"))
        self.assertNotRegex(code, r"kubectl[^\n]* (delete|apply|scale|patch|create)\b")

    def test_read_only_scripts_never_modify_the_cluster(self):
        for name in ("check-health.sh", "cluster-lib.sh", "preflight.sh"):
            code = "\n".join(
                line for line in (SCRIPTS / name).read_text().splitlines() if not line.lstrip().startswith("#")
            )
            self.assertNotRegex(code, r"kubectl[^\n]* (delete|apply|scale|patch|create|label)\b", name)

    def test_run_job_always_resumes_the_speed_job(self):
        script = (SCRIPTS / "run-job.sh").read_text()
        self.assertIn("trap resume_speed EXIT", script)
        self.assertIn("--pause-speed", script)
        self.assertIn("delete job", script)
        self.assertIn("apply -k", script)


def load_module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class OffsetLagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lag = load_module(SCRIPTS / "offset_lag.py", "offset_lag")
        cls.exporter = load_module(MONITORING / "pipeline_exporter.py", "pipeline_exporter")

    CHECKPOINT = (
        'v1\n{"batchWatermarkMs":0,"batchTimestampMs":1,"conf":{"x":"y"}}\n'
        '{"air_quality_raw":{"0":120,"1":100,"2":90},"weather_raw":{"0":10,"1":10,"2":10}}\n'
    )
    MANIFEST = json.dumps(
        {"cutoff": [
            {"topic": "air_quality_raw", "topic_epoch": "e1", "partition": 0, "start_offset": 0, "end_offset": 99},
            {"topic": "air_quality_raw", "topic_epoch": "e1", "partition": 1, "start_offset": 0, "end_offset": 49},
            {"topic": "weather_raw", "topic_epoch": "e1", "partition": 0, "start_offset": 0, "end_offset": 9},
        ]}
    )  # fmt: skip
    KAFKA = "air_quality_raw:0:150\nair_quality_raw:1:100\nair_quality_raw:2:90\nweather_raw:0:10\nnoise line\n"

    def test_kafka_log_end_parsing_ignores_noise(self):
        self.assertEqual(
            self.lag.parse_kafka_end(self.KAFKA),
            {"air_quality_raw": {"0": 150, "1": 100, "2": 90}, "weather_raw": {"0": 10}},
        )

    def test_checkpoint_offsets_skip_the_metadata_line(self):
        parsed = self.lag.parse_checkpoint_offsets(self.CHECKPOINT)
        self.assertEqual(parsed["air_quality_raw"], {"0": 120, "1": 100, "2": 90})
        self.assertNotIn("conf", parsed)

    def test_archive_frontier_is_one_past_the_last_committed_offset(self):
        self.assertEqual(
            self.lag.parse_manifest_frontier(self.MANIFEST),
            {"air_quality_raw": {"0": 100, "1": 50}, "weather_raw": {"0": 10}},
        )

    def test_lag_is_log_end_minus_position_and_never_negative(self):
        end = self.lag.parse_kafka_end(self.KAFKA)
        speed = self.lag.lag(end, self.lag.parse_checkpoint_offsets(self.CHECKPOINT))
        self.assertEqual(speed["topics"]["air_quality_raw"]["lag"], 30)  # 150-120, 0, 0
        archive = self.lag.lag(end, self.lag.parse_manifest_frontier(self.MANIFEST))
        # partition 2 was never archived: counted from offset 0, partition 1 is 50 behind
        self.assertEqual(archive["topics"]["air_quality_raw"]["partitions"], {"0": 50, "1": 50, "2": 90})
        self.assertEqual(self.lag.lag({"t": {"0": 5}}, {"t": {"0": 9}})["total_lag"], 0)

    def test_a_topic_nobody_read_is_reported_instead_of_invented(self):
        result = self.lag.lag({"source_catalog": {"0": 7}}, {"air_quality_raw": {"0": 1}})
        self.assertTrue(result["topics"]["source_catalog"]["unread"])
        self.assertEqual(result["total_lag"], 0)

    def test_exporter_parsers_agree_with_the_script_helpers(self):
        self.assertEqual(
            self.exporter.parse_checkpoint_offsets(self.CHECKPOINT),
            self.lag.parse_checkpoint_offsets(self.CHECKPOINT),
        )
        self.assertEqual(
            self.exporter.parse_manifest_frontier(self.MANIFEST),
            self.lag.parse_manifest_frontier(self.MANIFEST),
        )

    def test_exporter_escapes_label_values(self):
        line = self.exporter.sample("m", 1, topic='a"b\\c')
        self.assertEqual(line, 'm{topic="a\\"b\\\\c"} 1')


@unittest.skipUnless(importlib.util.find_spec("yaml"), "needs PyYAML: pip install '.[deploy]'")
class StationMapMonitoringTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.exporter = load_module(MONITORING / "pipeline_exporter.py", "pipeline_station_map")

    def setUp(self):
        self.latest = Mock()
        self.catalog = Mock()
        self.database = {
            "latest_measurements": self.latest,
            "stations": self.catalog,
        }
        self.period_end = datetime(2026, 5, 1, 12, tzinfo=timezone.utc)

    def point(self, station_id, longitude, latitude, **fields):
        return {
            "_id": station_id,
            "geo": {"type": "Point", "coordinates": [longitude, latitude]},
            **fields,
        }

    def test_station_coordinates_keep_geojson_axis_order(self):
        station = self.point("openaq:1", 105.83, 21.03)
        self.assertEqual(self.exporter.station_coordinates(station), (21.03, 105.83))
        self.assertEqual(
            self.exporter.station_coordinates(self.point("openaq:2", 180, -90)),
            (-90, 180),
        )
        self.assertEqual(
            self.exporter.station_coordinates(self.point("openaq:3", 0, 0)),
            (0, 0),
        )

    def test_missing_or_invalid_coordinates_do_not_become_markers(self):
        for geo in (
            None,
            "invalid",
            {"type": "LineString", "coordinates": [1, 2]},
            {"type": "Point", "coordinates": [1]},
            {"type": "Point", "coordinates": ["105.83", 21.03]},
            {"type": "Point", "coordinates": [True, 21.03]},
            {"type": "Point", "coordinates": [0, float("nan")]},
            {"type": "Point", "coordinates": [float("inf"), 0]},
            {"type": "Point", "coordinates": [181, 0]},
            {"type": "Point", "coordinates": [0, -91]},
        ):
            with self.subTest(geo=geo):
                self.assertIsNone(self.exporter.station_coordinates({"geo": geo}))

    def test_export_joins_with_catalog_once_and_preserves_the_report_time(self):
        self.latest.aggregate.return_value = [
            {"_id": "openaq:2", "period_end": self.period_end},
            {"_id": "openaq:3", "period_end": self.period_end},
            {"_id": "openaq:1", "period_end": self.period_end.replace(tzinfo=None)},
            {"_id": "openaq:4", "period_end": None},
        ]
        self.catalog.find.return_value = [
            self.point("openaq:1", 105.83, 21.03, name='Cầu Giấy "West"'),
            {"_id": "openaq:2", "name": "No position"},
            self.point("openaq:4", 108.22, 16.07),
        ]

        lines = self.exporter.station_map_lines(self.database)

        (line,) = lines
        expected_time = int(self.period_end.timestamp())
        self.assertTrue(line.startswith("urban_air_station_pm25_latest_timestamp_seconds{"))
        self.assertTrue(line.endswith(f"}} {expected_time}"))
        self.assertIn('latitude="21.03"', line)
        self.assertIn('longitude="105.83"', line)
        self.assertIn('station_id="openaq:1"', line)
        self.assertIn(r'station="Cầu Giấy \"West\""', line)
        self.catalog.find.assert_called_once_with(
            {"_id": {"$in": ["openaq:2", "openaq:3", "openaq:1", "openaq:4"]}},
            {"geo": 1, "name": 1},
            max_time_ms=self.exporter.STATION_MAP_QUERY_MS,
        )

    def test_empty_measurements_do_not_query_the_catalog(self):
        self.latest.aggregate.return_value = []
        self.assertEqual(self.exporter.station_map_lines(self.database), [])
        self.catalog.find.assert_not_called()

    def test_pm25_query_caps_recent_candidates_and_exports_only_the_marker_limit(self):
        station_ids = [f"openaq:{index:03d}" for index in range(self.exporter.STATION_MAP_LIMIT + 2)]
        self.latest.aggregate.return_value = [
            {"_id": station_id, "period_end": self.period_end}
            for station_id in station_ids
        ]
        self.catalog.find.return_value = [
            self.point(station_id, 106.63, 10.82)
            for station_id in reversed(station_ids)
        ]
        lines = self.exporter.station_map_lines(self.database)
        pipeline, = self.latest.aggregate.call_args.args
        self.assertEqual(pipeline[0]["$match"]["parameter"], "pm25")
        self.assertEqual(pipeline[0]["$match"]["period_end"]["$type"], "date")
        self.assertEqual(pipeline[1], {"$group": {
            "_id": "$station_id",
            "period_end": {"$max": "$period_end"},
        }})
        self.assertEqual(pipeline[2], {"$sort": {"period_end": -1, "_id": 1}})
        self.assertEqual(pipeline[3], {"$limit": self.exporter.STATION_MAP_CANDIDATES})
        self.assertEqual(
            self.latest.aggregate.call_args.kwargs,
            {"maxTimeMS": self.exporter.STATION_MAP_QUERY_MS},
        )
        self.assertEqual(len(lines), self.exporter.STATION_MAP_LIMIT)
        self.assertIn(f'station="{station_ids[0]}"', lines[0])
        self.assertIn(f'station_id="{station_ids[self.exporter.STATION_MAP_LIMIT - 1]}"', lines[-1])

    def test_grafana_reads_one_instant_table_and_uses_numeric_coordinates(self):
        dashboard = json.loads((MONITORING / "urban-air.json").read_text())
        (panel,) = [item for item in dashboard["panels"] if item["type"] == "geomap"]
        (target,) = panel["targets"]
        self.assertEqual(target["datasource"]["uid"], "prometheus")
        self.assertEqual(target["format"], "table")
        self.assertTrue(target["instant"])
        self.assertFalse(target["range"])
        self.assertIn(
            'time() - urban_air_station_pm25_latest_timestamp_seconds{job="pipeline"}',
            target["expr"],
        )
        convert, organize = panel["transformations"]
        self.assertEqual(convert["id"], "convertFieldType")
        self.assertEqual(
            {entry["targetField"]: entry["destinationType"]
             for entry in convert["options"]["conversions"]},
            {"latitude": "number", "longitude": "number"},
        )
        (layer,) = panel["options"]["layers"]
        self.assertEqual(layer["location"], {
            "mode": "coords",
            "latitude": "latitude",
            "longitude": "longitude",
        })
        self.assertTrue(layer["tooltip"])
        self.assertEqual(
            layer["config"]["style"]["color"]["field"],
            organize["options"]["renameByName"]["Value"],
        )
        self.assertLessEqual(
            max(item["gridPos"]["y"] + item["gridPos"]["h"]
                for item in dashboard["panels"] if item != panel),
            panel["gridPos"]["y"],
        )


@unittest.skipUnless(importlib.util.find_spec("yaml"), "needs PyYAML: pip install '.[deploy]'")
class HistoryAndMonitoringTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import yaml

        def load(path):
            return [o for o in yaml.safe_load_all(path.read_text()) if o]

        cls.yaml = yaml
        cls.load = staticmethod(load)
        cls.history = load(K3S / "spark-history.yaml")
        cls.ui = load(K3S / "spark-ui.yaml")
        resources = yaml.safe_load((MONITORING / "kustomization.yaml").read_text())["resources"]
        cls.monitoring = [o for name in resources for o in load(MONITORING / name)]
        cls.main_workloads = {
            o["metadata"]["name"]: o
            for p in MANIFESTS
            if p.name != "kustomization.yaml"
            for o in load(p)
            if o["kind"] in ("Deployment", "StatefulSet", "Job")
        }

    def workload_kinds(self, kinds=("Deployment", "DaemonSet")):
        return [o for o in self.monitoring if o["kind"] in kinds]

    @staticmethod
    def pod_requests(workload):
        cpu = request = limit = 0.0
        for container in workload["spec"]["template"]["spec"]["containers"]:
            cpu += amount(container["resources"]["requests"]["cpu"], CPU)
            request += amount(container["resources"]["requests"]["memory"], MEMORY)
            limit += amount(container["resources"]["limits"]["memory"], MEMORY)
        return cpu, request, limit

    def test_history_server_reads_the_event_directory_and_is_bounded(self):
        service, deployment = self.history
        self.assertEqual(service["spec"]["ports"][0]["port"], 18080)
        pod = deployment["spec"]["template"]["spec"]
        container = pod["containers"][0]
        self.assertEqual(container["image"], "urban-air-quality-spark-k8s:local")
        self.assertEqual(container["imagePullPolicy"], "Never")
        self.assertIn("org.apache.spark.deploy.history.HistoryServer", container["args"])
        self.assertEqual(pod["serviceAccountName"], "app")  # no Kubernetes API access
        self.assertLessEqual(amount(container["resources"]["limits"]["memory"], MEMORY), 1)

    def test_spark_ui_services_select_the_permanent_spark_pods(self):
        services = {s["metadata"]["name"]: s for s in self.ui}
        self.assertEqual(services["spark-speed-ui"]["spec"]["selector"], {"app.kubernetes.io/name": "spark-speed"})
        self.assertEqual(services["spark-speed-ui"]["spec"]["ports"][0]["port"], 4040)
        self.assertEqual(services["archiver-ui"]["spec"]["selector"], {"app.kubernetes.io/name": "archiver"})
        for name in ("spark-ui.yaml", "spark-history.yaml"):
            self.assertIn(name, (K3S / "kustomization.yaml").read_text())

    def test_monitoring_is_not_part_of_the_permanent_stack(self):
        listed = (K3S / "kustomization.yaml").read_text()
        self.assertNotIn("monitoring", listed)
        self.assertNotIn("overlays", listed)

    def test_exporter_uses_the_live_speed_checkpoint(self):
        def container_env(deployment):
            container = deployment["spec"]["template"]["spec"]["containers"][0]
            return {v["name"]: v["value"] for v in container["env"] if "value" in v}

        speed = container_env(self.main_workloads["spark-speed"])
        checkpoint = urlsplit(speed["STREAMING_CHECKPOINT_LOCATION"]).path
        workload = next(o for o in self.workload_kinds() if o["metadata"]["name"] == "pipeline-exporter")
        self.assertEqual(container_env(workload)["SPEED_CHECKPOINT"], checkpoint)

        with patch.dict(os.environ):
            os.environ.pop("SPEED_CHECKPOINT", None)
            exporter = load_module(MONITORING / "pipeline_exporter.py", "pipeline_exporter_defaults")
        self.assertEqual(exporter.SPEED_CHECKPOINT, checkpoint)

    def test_monitoring_images_are_pinned_by_digest_and_workloads_are_bounded(self):
        for workload in self.workload_kinds():
            pod = workload["spec"]["template"]["spec"]
            name = workload["metadata"]["name"]
            self.assertIs(pod["enableServiceLinks"], False, name)
            for container in pod["containers"]:
                image = container["image"]
                if not image.endswith(":local"):
                    self.assertRegex(image, r":v?\d[\w.]*@sha256:[0-9a-f]{64}$", name)
                else:
                    self.assertEqual(container["imagePullPolicy"], "Never", name)
                self.assertIn("readinessProbe", container, name)
                self.assertTrue(container["resources"]["requests"]["cpu"], name)
                self.assertTrue(container["resources"]["limits"]["memory"], name)
                self.assertIs(container["securityContext"]["allowPrivilegeEscalation"], False, name)

    def test_monitoring_exposes_nothing_and_only_node_exporter_touches_the_host(self):
        for path in MONITORING.glob("*.yaml"):
            text = path.read_text()
            self.assertNotRegex(text, r"NodePort|LoadBalancer|externalIPs|hostPort|kind:\s*Ingress\b|privileged:\s*true", path.name)
            self.assertNotRegex(text, r"(?m)^kind:\s*Secret\b|secretGenerator", path.name)
        for workload in self.workload_kinds():
            pod = workload["spec"]["template"]["spec"]
            host_access = bool(pod.get("hostNetwork")) or any("hostPath" in v for v in pod.get("volumes", []))
            self.assertEqual(host_access, workload["metadata"]["name"] == "node-exporter", workload["metadata"]["name"])
        (node_exporter,) = [w for w in self.workload_kinds(("DaemonSet",))]
        for mount in node_exporter["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]:
            self.assertTrue(mount["readOnly"], mount["name"])

    def test_only_the_pipeline_exporter_holds_database_credentials(self):
        holders = {}
        for workload in self.workload_kinds():
            for container in workload["spec"]["template"]["spec"]["containers"]:
                for source in container.get("envFrom", []):
                    if "secretRef" in source:
                        holders.setdefault(source["secretRef"]["name"], set()).add(workload["metadata"]["name"])
        self.assertEqual(holders["mongo-reader"], {"pipeline-exporter"})  # read-only user
        self.assertEqual(set(holders) - {"mongo-reader", "grafana-admin"}, set())
        for role in (o for o in self.monitoring if o["kind"] in ("Role", "ClusterRole")):
            for rule in role["rules"]:
                self.assertFalse({"secrets", "*"} & set(rule.get("resources", [])))
                self.assertFalse({"create", "update", "patch", "delete", "*"} & set(rule["verbs"]))

    def test_kustomization_references_exist_and_the_dashboard_parses(self):
        kustomization = self.yaml.safe_load((MONITORING / "kustomization.yaml").read_text())
        for resource in kustomization["resources"]:
            self.assertTrue((MONITORING / resource).is_file(), resource)
        for generator in kustomization["configMapGenerator"]:
            for entry in generator["files"]:
                self.assertTrue((MONITORING / entry.split("=")[-1]).is_file(), entry)
        dashboard = json.loads((MONITORING / "urban-air.json").read_text())
        self.assertGreaterEqual(len(dashboard["panels"]), 12)
        expressions = " ".join(t["expr"] for panel in dashboard["panels"] for t in panel["targets"])
        for metric in ("node_filesystem_avail_bytes", "kube_pod_container_status_restarts_total",
                       "kafka_topic_partition_current_offset", "urban_air_archive_next_offset",
                       "urban_air_dirty_keys", "metrics_executor_activeTasks"):  # fmt: skip
            self.assertIn(metric, expressions)
        config = (MONITORING / "prometheus.yml").read_text()
        for job in ("cadvisor", "node-exporter", "kube-state-metrics", "kafka", "pipeline", "spark-executors"):
            self.assertIn(f"job_name: {job}", config)
        self.yaml.safe_load(config)

    def test_serving_readiness_panel_compares_deployments_without_filling_gaps(self):
        dashboard = json.loads((MONITORING / "urban-air.json").read_text())
        panels = dashboard["panels"]
        (serving,) = [p for p in panels if p["title"] == "Serving readiness"]
        self.assertEqual(len({p["id"] for p in panels}), len(panels))
        self.assertEqual(serving["datasource"]["uid"], "prometheus")
        self.assertIs(serving["fieldConfig"]["defaults"]["custom"]["spanNulls"], False)

        selector = '{job="kube-state-metrics",namespace="urban-air",deployment=~"api|dashboard"}'
        series = {target["legendFormat"]: target["expr"] for target in serving["targets"]}
        self.assertEqual(series, {
            "{{deployment}} ready": "kube_deployment_status_replicas_ready" + selector,
            "{{deployment}} desired": "kube_deployment_spec_replicas" + selector,
        })
        for name in ("api", "dashboard"):
            self.assertEqual(self.main_workloads[name]["kind"], "Deployment")

    def test_monitoring_fits_the_headroom_and_its_requests_are_reported(self):
        cpu = request = limit = 0.0
        rows = []
        for workload in self.workload_kinds():
            copies = 2 if workload["kind"] == "DaemonSet" else 1  # one per node
            numbers = [value * copies for value in self.pod_requests(workload)]
            rows.append((workload["metadata"]["name"], *numbers))
            cpu, request, limit = cpu + numbers[0], request + numbers[1], limit + numbers[2]
        report = "\n".join(f"  {name:20s} cpu {c:.3f}  request {r:.3f} GiB  limit {m:.3f} GiB" for name, c, r, m in rows)
        print(
            f"\nmonitoring overlay (not in the permanent stack): cpu {cpu:.2f} vCPU, "
            f"memory request {request:.2f} GiB, memory limit {limit:.2f} GiB\n{report}",
            file=sys.stderr,
        )
        self.assertLessEqual(cpu, HEADROOM["cpu"] / 2)  # at most half of the headroom
        self.assertLessEqual(request, HEADROOM["memory_request"] / 4)
        self.assertLessEqual(limit, HEADROOM["memory_limit"] / 2)

    def test_permanent_stack_with_history_server_fits_each_node(self):
        conf = spark_conf("spark-cluster.conf")
        executor_memory = sum(float(conf[k].rstrip("g")) for k in ("spark.executor.memory", "spark.executor.memoryOverhead"))
        executor_cpu = float(conf["spark.kubernetes.executor.request.cores"])

        def totals(names):
            cpu = executor_cpu
            limit = executor_memory
            for name in names:
                c, _, m = self.pod_requests(self.main_workloads[name])
                copies = 1
                cpu, limit = cpu + c * copies, limit + m * copies
            return cpu, limit

        floating = ["spark-speed", "archiver", "collector", "api", "dashboard", "spark-history"]
        for pinned in (["kafka", "hdfs-namenode", "hdfs-datanode"], ["mongodb", "hdfs-datanode"]):
            cpu, limit = totals([*pinned, *floating])
            self.assertLessEqual(cpu, 4 - 0.75, pinned)  # K3s keeps 0.5 reserved; 0.75 is stricter
            self.assertLessEqual(limit, 16 - 2, pinned)

    def test_overlay_differs_from_the_base_only_in_the_documented_settings(self):
        overlay = SINGLE_NODE
        cluster = {**spark_conf("spark-cluster.conf")}
        modified = dict(line.split(None, 1) for line in (overlay / "spark-cluster.conf").read_text().splitlines()
                        if line and not line.startswith("#"))  # fmt: skip
        changed = {k for k in cluster if cluster[k].strip() != modified.get(k, "").strip()}
        self.assertEqual(changed, {"spark.executor.instances", "spark.hadoop.dfs.replication", "spark.sql.shuffle.partitions"})
        self.assertEqual(modified["spark.hadoop.dfs.replication"].strip(), "1")
        base_hdfs = hadoop_conf("hdfs-site.xml")
        tree = ET.parse(overlay / "hdfs-site.xml").getroot()
        single = {p.findtext("name"): p.findtext("value") for p in tree.iter("property")}
        self.assertEqual({k for k in base_hdfs if base_hdfs[k] != single[k]}, {"dfs.replication", "dfs.datanode.du.reserved"})
        self.assertEqual(single["dfs.replication"], "1")
        local = (overlay / "spark-local.conf").read_text()
        self.assertIn("spark.hadoop.dfs.replication 1", local)
        kustomization = self.yaml.safe_load((overlay / "kustomization.yaml").read_text())
        self.assertEqual(kustomization["resources"], ["../../k3s"])
        patched = {p["target"]["name"] for p in kustomization["patches"]}
        self.assertTrue({"hdfs-datanode", "mongodb", "urban-air-mongodb", "kafka", "archiver", "init-hdfs"} <= patched)


if __name__ == "__main__":
    unittest.main()
