"""Static checks of deploy/: exposure, pinning, capacity and one-time init scripts.

These read the files only. They do not prove that anything runs on a cluster.
"""

import importlib.util
import os
import re
import shutil
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

from streaming.archive import DATASET_TOPICS
from streaming.archive import parser as archive_parser

DEPLOY = Path(__file__).resolve().parents[1] / "deploy"
K3S = DEPLOY / "k3s"
CONFIG = K3S / "config"
MANIFESTS = sorted(p for p in K3S.rglob("*.yaml") if p.parent != CONFIG)
BASH = shutil.which("bash")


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
                r"^(urban-air-quality-[a-z0-9-]+:local|[a-z/]+:\d[\w.]*@sha256:[0-9a-f]{64})$",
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
            self.assertIn(pod["serviceAccountName"], ("app", "spark-driver"), name)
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
        floating = ["spark-speed", "archiver", "collector", "api", "dashboard"]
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
                if "configMap" in volume:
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
        self.assertEqual(holders["mongo-reader"], {"api"})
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


if __name__ == "__main__":
    unittest.main()
