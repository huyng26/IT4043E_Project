"""Static checks of the speed-layer manifests: ``spark-speed.yaml`` and ``jobs/speed-experiment``.

They read files only and prove nothing about a running cluster. They check that the
manifests match the CLI and the shared topic allowlist, so a typo fails here and not
on the VM.
"""

import importlib.util
import re
import unittest
from pathlib import Path

try:
    import yaml
except ImportError as error:
    raise unittest.SkipTest("PyYAML is not installed") from error

from streaming.quality.contracts_v2 import EXPERIMENT_TOPICS
from streaming.speed import checkpoint_path, parser

K3S = Path(__file__).resolve().parents[1] / "deploy" / "k3s"
JOB_DIR = K3S / "jobs" / "speed-experiment"
IMAGE = "urban-air-quality-spark-k8s:local"
ENVELOPE_MEMORY_LIMIT_MI = 1536  # same driver envelope as jobs/batch


def load(path):
    return list(yaml.safe_load_all(path.read_text()))


def mebibytes(text):
    return int(text[:-2]) * (1024 if text.endswith("Gi") else 1)


class ManifestCase(unittest.TestCase):
    def check_pod(self, pod, name):
        self.assertEqual(pod["serviceAccountName"], "spark-driver", name)
        self.assertIs(pod["enableServiceLinks"], False, name)
        (container,) = pod["containers"]
        self.assertEqual(container["image"], IMAGE)
        self.assertEqual(container["imagePullPolicy"], "Never")
        self.assertIs(container["securityContext"]["allowPrivilegeEscalation"], False)
        resources = container["resources"]
        self.assertTrue(resources["requests"]["cpu"])
        self.assertLessEqual(mebibytes(resources["limits"]["memory"]), ENVELOPE_MEMORY_LIMIT_MI)
        self.assertLessEqual(mebibytes(resources["requests"]["memory"]), 1024)
        env = {e["name"]: e for e in container.get("env", [])}
        self.assertTrue(env["SPARK_MASTER"]["value"].startswith("k8s://"))
        self.assertEqual(env["SPARK_DEFAULTS_FILE"]["value"], "/etc/spark-k8s/spark-defaults.conf")
        for item in container.get("env", []):  # no credentials inline
            self.assertNotRegex(item["name"], r"PASSWORD|SECRET|TOKEN|KEY|MONGO_URI")
        sources = {s.get("secretRef", {}).get("name") for s in container["envFrom"]}
        self.assertIn("mongo-app", sources)
        volumes = {v["name"]: v for v in pod["volumes"]}
        self.assertEqual(volumes["config"]["configMap"]["name"], "spark-config")
        return container

    def module_args(self, container):
        args = container["args"]
        self.assertEqual(args[:2], ["driver", "streaming.speed"])
        self.assertIsNotNone(importlib.util.find_spec("streaming.speed"))
        return args[2:]


class LiveSpeedTests(ManifestCase):
    def setUp(self):
        (self.deployment,) = load(K3S / "spark-speed.yaml")

    def test_runs_the_live_speed_module_as_the_only_writer(self):
        spec = self.deployment["spec"]
        self.assertEqual(self.deployment["metadata"]["name"], "spark-speed")
        self.assertEqual((spec["replicas"], spec["strategy"]["type"]), (1, "Recreate"))
        self.assertEqual(spec["selector"]["matchLabels"], {"app.kubernetes.io/name": "spark-speed"})
        self.assertEqual(spec["template"]["metadata"]["labels"], {"app.kubernetes.io/name": "spark-speed"})
        pod = spec["template"]["spec"]
        container = self.check_pod(pod, "spark-speed")
        args = parser().parse_args(self.module_args(container))
        self.assertEqual((args.scope, args.run_id, args.available_now), ("live", None, False))
        self.assertIn("readinessProbe", container)
        ports = {p["name"]: p["containerPort"] for p in container.get("ports", [])}
        self.assertEqual(ports.get("ui"), 4040)

    def test_checkpoint_is_the_new_hdfs_speed_path(self):
        expected = checkpoint_path("hdfs://hdfs-namenode:8020/urban-air", "live", "live", ())
        self.assertEqual(expected, "hdfs://hdfs-namenode:8020/urban-air/checkpoints/speed/live/live/v2")
        self.assertNotIn("speed/live/live/v1", (K3S / "spark-speed.yaml").read_text())
        container = self.deployment["spec"]["template"]["spec"]["containers"][0]
        env = {e["name"]: e.get("value") for e in container["env"]}
        self.assertEqual(env.get("STREAMING_CHECKPOINT_LOCATION"), expected)

    def test_validated_arguments_use_the_live_database_and_checkpoint(self):
        try:
            from streaming.speed import validate_args
        except ImportError:  # pragma: no cover
            self.skipTest("streaming.speed is unavailable")
        try:
            import pymongo  # noqa: F401
        except ImportError:
            self.skipTest("pymongo is not installed")
        expected = "hdfs://hdfs-namenode:8020/urban-air/checkpoints/speed/live/live/v2"
        args = parser().parse_args(
            ["--scope=live", "--checkpoint-root=hdfs://hdfs-namenode:8020/urban-air"])
        settings = validate_args(args, {"MONGO_DATABASE": "urban_air_quality"})
        self.assertEqual(settings["database"], "urban_air_quality")
        self.assertEqual(settings["checkpoint"], expected)
        self.assertEqual(settings["topics"],
                         ("air_quality_raw", "weather_raw", "air_quality_latest", "source_catalog"))
        # When launched by deploy/k3s/spark-speed.yaml without --checkpoint-root, live reads
        # STREAMING_CHECKPOINT_LOCATION directly.
        k8s_args = parser().parse_args(["--scope=live"])
        k8s_settings = validate_args(k8s_args, {
            "MONGO_DATABASE": "urban_air_quality",
            "ARCHIVE_ROOT": "hdfs://hdfs-namenode:8020/urban-air",
            "STREAMING_CHECKPOINT_LOCATION": expected,
        })
        self.assertEqual(k8s_settings["checkpoint"], expected)
        # Experiment scope never inherits STREAMING_CHECKPOINT_LOCATION.
        exp_args = parser().parse_args(
            ["--scope=experiment", "--run-id=r1", "--topics=quality_replay_noisy",
             "--database=urban_air_quality_quality"])
        exp_settings = validate_args(exp_args, {
            "ARCHIVE_ROOT": "hdfs://hdfs-namenode:8020/urban-air",
            "STREAMING_CHECKPOINT_LOCATION": expected,
        })
        self.assertNotEqual(exp_settings["checkpoint"], expected)
        self.assertIn("/experiment/r1/", exp_settings["checkpoint"])


class ExperimentJobTests(ManifestCase):
    def setUp(self):
        (self.job,) = load(JOB_DIR / "job.yaml")
        (self.kustomization,) = load(JOB_DIR / "kustomization.yaml")
        (generator,) = self.kustomization["configMapGenerator"]
        self.params = dict(item.partition("=")[::2] for item in generator["literals"])
        self.params = {k: v.split(" #")[0] for k, v in self.params.items()}

    def test_is_a_bounded_job_in_the_namespace(self):
        self.assertEqual(self.job["kind"], "Job")
        self.assertEqual(self.job["metadata"]["name"], "speed-experiment")
        self.assertEqual(self.job["spec"]["template"]["metadata"]["labels"],
                         {"app.kubernetes.io/name": "speed-experiment"})
        self.assertEqual(self.kustomization["namespace"], "urban-air")
        self.assertEqual(self.kustomization["resources"], ["job.yaml"])
        self.assertEqual(self.job["spec"]["template"]["spec"]["restartPolicy"], "Never")
        container = self.check_pod(self.job["spec"]["template"]["spec"], "speed-experiment")
        mounts = {m["name"]: m["mountPath"] for m in container.get("volumeMounts", [])}
        self.assertEqual(mounts.get("config"), "/etc/spark-k8s")
        self.assertNotIn("readinessProbe", container)

    def test_parameters_and_arguments_match_the_cli(self):
        self.assertEqual(set(self.params), {"RUN_ID", "TOPICS", "RULE_VERSION"})
        container = self.job["spec"]["template"]["spec"]["containers"][0]
        env = {**self.params, "QUALITY_MONGO_DATABASE": "urban_air_quality_quality",
               "ARCHIVE_ROOT": "hdfs://hdfs-namenode:8020/urban-air", "RUN_ID": "pc-1-noisy"}
        arguments = []
        for argument in self.module_args(container):
            arguments.append(re.sub(r"\$\((\w+)\)", lambda m: env[m.group(1)], argument))
        args = parser().parse_args(arguments)
        self.assertEqual((args.scope, args.run_id, args.available_now),
                         ("experiment", "pc-1-noisy", True))
        self.assertEqual(args.database, "urban_air_quality_quality")
        self.assertIn(args.topics, EXPERIMENT_TOPICS)
        self.assertEqual(args.rule_version, "rules-v2")
        self.assertNotIn("--checkpoint", " ".join(container["args"]).replace("--checkpoint-root", ""))

    def test_default_topic_is_an_exact_allowlist_member(self):
        for value in self.params["TOPICS"].split(","):
            self.assertIn(value, EXPERIMENT_TOPICS)

    def test_checkpoint_is_separate_from_live_and_from_archive(self):
        root = "hdfs://hdfs-namenode:8020/urban-air"
        experiment = checkpoint_path(root, "experiment", "pc-1-noisy", ("quality_replay_noisy",))
        self.assertRegex(experiment, rf"^{root}/checkpoints/speed/experiment/pc-1-noisy/v1-[0-9a-f]{{8}}$")
        self.assertNotEqual(experiment, checkpoint_path(root, "live", "live", ()))
        self.assertNotIn("/archive/", experiment)

    def test_experiment_database_is_never_the_live_one(self):
        try:
            from streaming.speed import validate_args
            import pymongo  # noqa: F401
        except ImportError:
            self.skipTest("pymongo is not installed")
        base = ["--scope=experiment", "--run-id=r1", "--topics=quality_replay_noisy"]
        validate_args(parser().parse_args([*base, "--database=urban_air_quality_quality"]), {})
        for bad in ("urban_air_quality", "urban_air_quality_collector"):
            with self.assertRaises(ValueError):
                validate_args(parser().parse_args([*base, f"--database={bad}"]), {})
        for topics in ("quality_replay_noisy_extra", "air_quality_raw", ""):
            with self.assertRaises(ValueError):
                validate_args(parser().parse_args(
                    ["--scope=experiment", "--run-id=r1", f"--topics={topics}",
                     "--database=urban_air_quality_quality"]), {})


if __name__ == "__main__":
    unittest.main()
