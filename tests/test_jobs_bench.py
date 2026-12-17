"""Static manifest tests for deploy/k3s/jobs/bench/ and deploy/k3s/jobs/graph/ (P8.2, P9).

Checks the Kubernetes Job and Kustomization files against the frozen cluster contracts
(namespace, pinned local image with imagePullPolicy: Never, driver resource envelope,
spark-config mount for History Server event logs, no inline secrets, valid CLI args
pointing to importable Python modules, and compatibility with deploy/k3s/scripts/run-job.sh).
"""

import importlib.util
import re
import unittest
from pathlib import Path

from bench.generate import parser as generate_parser
from bench.graph import parser as graph_parser
from bench.run import parser as run_parser

K3S_JOBS = Path(__file__).resolve().parents[1] / "deploy" / "k3s" / "jobs"
BENCH_DIR = K3S_JOBS / "bench"
GRAPH_DIR = K3S_JOBS / "graph"

KUSTOMIZATIONS = [
    BENCH_DIR / "kustomization.yaml",
    BENCH_DIR / "generate" / "kustomization.yaml",
    BENCH_DIR / "run" / "kustomization.yaml",
    GRAPH_DIR / "kustomization.yaml",
]
JOB_MANIFESTS = {
    "bench-generate": BENCH_DIR / "generate" / "job.yaml",
    "bench-run": BENCH_DIR / "run" / "job.yaml",
    "station-graph": GRAPH_DIR / "job.yaml",
}
JOB_PARSERS = {
    "bench-generate": ("bench.generate", generate_parser),
    "bench-run": ("bench.run", run_parser),
    "station-graph": ("bench.graph", graph_parser),
}

CPU = {"m": 0.001}
MEMORY = {"Mi": 1 / 1024, "Gi": 1}


def _amount(value, units):
    text = str(value)
    for suffix, factor in units.items():
        if text.endswith(suffix):
            return float(text[: -len(suffix)]) * factor
    return float(text)


def _substitute(args, values):
    rendered = []
    for arg in args:
        text = arg
        for key, value in values.items():
            text = text.replace(f"$({key})", value)
        rendered.append(text)
    return rendered


class BenchJobsTextTests(unittest.TestCase):
    """Standard library only; always runs in CI without PyYAML."""

    def test_expected_kustomizations_and_jobs_exist(self):
        for path in [*KUSTOMIZATIONS, *JOB_MANIFESTS.values()]:
            self.assertTrue(path.is_file(), f"missing manifest: {path}")

    def test_nothing_is_exposed_and_no_inline_secrets(self):
        forbidden = re.compile(
            r"NodePort|LoadBalancer|externalIPs|hostPort|hostNetwork|hostPath"
            r"|kind:\s*(?:Ingress|Secret)\b|privileged:\s*true|secretGenerator"
        )
        for path in [*KUSTOMIZATIONS, *JOB_MANIFESTS.values()]:
            found = forbidden.findall(path.read_text(encoding="utf-8"))
            self.assertFalse(found, f"{path}: {found}")

    def test_job_manifests_match_run_job_script_pattern(self):
        # deploy/k3s/scripts/run-job.sh locates Jobs by `kind: Job` + `  name: <job>`.
        for expected_name, path in JOB_MANIFESTS.items():
            text = path.read_text(encoding="utf-8")
            self.assertRegex(text, r"(?m)^kind:\s*Job$", path)
            self.assertRegex(text, rf"(?m)^  name:\s*{re.escape(expected_name)}$", path)


@unittest.skipUnless(importlib.util.find_spec("yaml"), "needs PyYAML: pip install '.[deploy]'")
class BenchJobsManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import yaml

        cls.kustomizations = {
            path: yaml.safe_load(path.read_text(encoding="utf-8")) for path in KUSTOMIZATIONS
        }
        cls.jobs = {
            name: yaml.safe_load(path.read_text(encoding="utf-8"))
            for name, path in JOB_MANIFESTS.items()
        }

    def test_every_kustomization_targets_urban_air_and_top_level_bench_delegates_to_run(self):
        for path, doc in self.kustomizations.items():
            self.assertEqual(doc["kind"], "Kustomization", path)
            self.assertEqual(doc["namespace"], "urban-air", path)
        top_bench = self.kustomizations[BENCH_DIR / "kustomization.yaml"]
        self.assertIn("run", top_bench.get("resources", []))

    def test_job_pods_follow_cluster_driver_contract_and_envelope(self):
        for name, job in self.jobs.items():
            self.assertEqual(job["apiVersion"], "batch/v1", name)
            self.assertEqual(job["kind"], "Job", name)
            self.assertEqual(job["metadata"]["name"], name, name)
            self.assertEqual(job["spec"]["backoffLimit"], 0, name)

            template = job["spec"]["template"]
            labels = template["metadata"]["labels"]
            self.assertEqual(labels.get("app.kubernetes.io/name"), name, name)

            pod = template["spec"]
            self.assertEqual(pod["restartPolicy"], "Never", name)
            self.assertEqual(pod["serviceAccountName"], "spark-driver", name)
            self.assertIs(pod["enableServiceLinks"], False, name)

            # History Server event logs rely on the spark-config ConfigMap mount.
            volumes = {v["name"]: v for v in pod.get("volumes", [])}
            self.assertIn("config", volumes, name)
            self.assertEqual(volumes["config"]["configMap"]["name"], "spark-config", name)

            (container,) = pod["containers"]
            self.assertEqual(container["image"], "urban-air-quality-spark-k8s:local", name)
            self.assertEqual(container["imagePullPolicy"], "Never", name)
            self.assertIs(container["securityContext"]["allowPrivilegeEscalation"], False, name)

            # Active Spark driver resource envelope from docs/deployment.md: 0.3 CPU, 1 GiB req, 1.5 GiB limit.
            resources = container["resources"]
            self.assertLessEqual(_amount(resources["requests"]["cpu"], CPU), 0.3, name)
            self.assertLessEqual(_amount(resources["requests"]["memory"], MEMORY), 1.0, name)
            self.assertLessEqual(_amount(resources["limits"]["memory"], MEMORY), 1.5, name)

            mounts = {m["name"]: m["mountPath"] for m in container.get("volumeMounts", [])}
            self.assertEqual(mounts.get("config"), "/etc/spark-k8s", name)

            env = {item["name"]: item for item in container.get("env", [])}
            self.assertEqual(env["SPARK_MASTER"]["value"], "k8s://https://kubernetes.default.svc:443", name)
            self.assertEqual(env["SPARK_DEFAULTS_FILE"]["value"], "/etc/spark-k8s/spark-defaults.conf", name)
            self.assertIn("POD_IP", env, name)
            self.assertIn("POD_NAME", env, name)
            for key, item in env.items():
                self.assertNotRegex(key.lower(), r"password|secret|token|uri", f"{name}: inline env {key}")

            env_from_cms = [s["configMapRef"]["name"] for s in container.get("envFrom", []) if "configMapRef" in s]
            self.assertIn("app-config", env_from_cms, name)
            self.assertIn(f"{name}-params", env_from_cms, name)

    def test_params_configmaps_exist_without_hash_suffix(self):
        for name, job_path in JOB_MANIFESTS.items():
            kust = self.kustomizations[job_path.parent / "kustomization.yaml"]
            self.assertIs(kust.get("generatorOptions", {}).get("disableNameSuffixHash"), True, name)
            generators = {g["name"]: g for g in kust.get("configMapGenerator", [])}
            self.assertIn(f"{name}-params", generators, name)

    def test_job_args_point_to_importable_modules_and_parse_with_real_clis(self):
        for name, job in self.jobs.items():
            expected_module, make_parser = JOB_PARSERS[name]
            (container,) = job["spec"]["template"]["spec"]["containers"]
            args = container["args"]
            self.assertEqual(args[0], "driver", name)
            self.assertEqual(args[1], expected_module, name)
            self.assertIsNotNone(importlib.util.find_spec(expected_module), expected_module)

            kust = self.kustomizations[JOB_MANIFESTS[name].parent / "kustomization.yaml"]
            (gen,) = kust["configMapGenerator"]
            values = {"ARCHIVE_ROOT": "hdfs://hdfs-namenode:8020/urban-air"}
            for literal in gen["literals"]:
                key, _, value = literal.partition("=")
                values[key] = value
            cli_args = _substitute(args[2:], values)
            for arg in cli_args:
                self.assertNotIn("$(", arg, f"{name}: unresolved placeholder in {arg}")
            parsed = make_parser().parse_args(cli_args)
            self.assertEqual(parsed.root, "hdfs://hdfs-namenode:8020/urban-air", name)

            if name == "station-graph":
                # Also verify the correlation-weighted mode with populated optional parameters.
                weighted = {
                    **values,
                    "MEASUREMENTS": "hdfs://hdfs-namenode:8020/urban-air/batch/live/live/rules-v2/g1/pm25_hourly",
                    "TRAIN_START": "2026-01-01T00:00:00Z",
                    "TRAIN_END": "2026-01-15T00:00:00Z",
                    "MIN_CORRELATION": "0.3",
                    "GRAPH_VERSION": "v1-corr",
                }
                parsed_w = make_parser().parse_args(_substitute(args[2:], weighted))
                self.assertEqual(parsed_w.min_correlation, 0.3)
                self.assertEqual(parsed_w.train_start, "2026-01-01T00:00:00Z")
                self.assertEqual(parsed_w.graph_version, "v1-corr")


if __name__ == "__main__":
    unittest.main()
