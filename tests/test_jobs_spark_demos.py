"""Offline Kubernetes manifest checks for deploy/k3s/jobs/spark-demos/."""

import importlib
import importlib.util
import unittest
from pathlib import Path

from streaming.demos.__main__ import parser as demos_parser
from streaming.demos.common import DEMO_NAMES

JOB_DIR = Path(__file__).resolve().parents[1] / "deploy" / "k3s" / "jobs" / "spark-demos"
CPU_UNITS = {"m": 0.001}
MEM_UNITS = {"Mi": 1 / 1024, "Gi": 1.0}


def _amount(value: object, units: dict[str, float]) -> float:
    text = str(value)
    for suffix, factor in units.items():
        if text.endswith(suffix):
            return float(text[: -len(suffix)]) * factor
    return float(text)


@unittest.skipUnless(importlib.util.find_spec("yaml"), "needs PyYAML: pip install '.[deploy]'")
class SparkDemosJobManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import yaml

        cls.kustomization = yaml.safe_load((JOB_DIR / "kustomization.yaml").read_text())
        cls.job = yaml.safe_load((JOB_DIR / "job.yaml").read_text())

    def test_kustomization_namespace_and_params(self):
        self.assertEqual(self.kustomization["namespace"], "urban-air")
        self.assertIn("job.yaml", self.kustomization["resources"])
        self.assertTrue(self.kustomization["generatorOptions"]["disableNameSuffixHash"])
        generators = {
            g["name"]: dict(item.split("=", 1) for item in g["literals"])
            for g in self.kustomization["configMapGenerator"]
        }
        self.assertIn("spark-demos-params", generators)
        params = generators["spark-demos-params"]
        self.assertIn(params["DEMO"], DEMO_NAMES)
        self.assertTrue(params["SOURCE"])
        self.assertEqual(
            params["OUTPUT_ROOT"], "hdfs://hdfs-namenode:8020/urban-air/diagnostics"
        )
        self.assertGreaterEqual(int(params["MAX_SECONDS"]), 0)

    def test_job_security_image_resources_and_spark_config(self):
        self.assertEqual(self.job["kind"], "Job")
        self.assertEqual(self.job["metadata"]["name"], "spark-demos")
        template = self.job["spec"]["template"]
        self.assertEqual(template["metadata"]["labels"]["app.kubernetes.io/name"], "spark-demos")

        pod = template["spec"]
        self.assertEqual(pod["restartPolicy"], "Never")
        self.assertEqual(pod["serviceAccountName"], "spark-driver")
        self.assertIs(pod["enableServiceLinks"], False)

        (container,) = pod["containers"]
        self.assertEqual(container["image"], "urban-air-quality-spark-k8s:local")
        self.assertEqual(container["imagePullPolicy"], "Never")
        self.assertIs(container["securityContext"]["allowPrivilegeEscalation"], False)

        # Within the active Spark driver envelope (0.3 vCPU, 1 GiB req, 1.5 GiB limit)
        res = container["resources"]
        self.assertLessEqual(_amount(res["requests"]["cpu"], CPU_UNITS), 0.3)
        self.assertLessEqual(_amount(res["requests"]["memory"], MEM_UNITS), 1.0)
        self.assertLessEqual(_amount(res["limits"]["memory"], MEM_UNITS), 1.5)

        # Mounts spark-config so cluster executors and History Server event logs apply
        vol_names = {v["name"]: v["configMap"]["name"] for v in pod["volumes"] if "configMap" in v}
        self.assertIn("spark-config", vol_names.values())
        mounts = {m["name"]: m["mountPath"] for m in container["volumeMounts"]}
        self.assertIn("/etc/spark-k8s", mounts.values())
        env = {e["name"]: e.get("value") for e in container["env"]}
        self.assertEqual(env["SPARK_DEFAULTS_FILE"], "/etc/spark-k8s/spark-defaults.conf")
        self.assertEqual(env["SPARK_MASTER"], "k8s://https://kubernetes.default.svc:443")

        # No inline secrets
        env_from_cms = {e["configMapRef"]["name"] for e in container["envFrom"] if "configMapRef" in e}
        self.assertEqual(env_from_cms, {"app-config", "spark-demos-params"})
        self.assertFalse(any("secretRef" in e for e in container["envFrom"]))

    def test_job_args_target_importable_module_and_valid_cli(self):
        (container,) = self.job["spec"]["template"]["spec"]["containers"]
        args = container["args"]
        self.assertEqual(args[0], "driver")
        module_name = args[1]
        self.assertEqual(module_name, "streaming.demos")
        self.assertIsNotNone(importlib.util.find_spec(module_name))

        cli_template = args[2:]
        for demo in DEMO_NAMES:
            tokens = {
                "$(DEMO)": demo,
                "$(SOURCE)": "air_quality_raw,weather_raw",
                "$(OUTPUT_ROOT)": "hdfs://hdfs-namenode:8020/urban-air/diagnostics",
                "$(MAX_SECONDS)": "60",
            }
            resolved = [
                arg if not any(k in arg for k in tokens) else _subst(arg, tokens)
                for arg in cli_template
            ]
            parsed = demos_parser().parse_args(resolved)
            self.assertEqual(parsed.demo, demo)
            self.assertEqual(parsed.max_seconds, 60)


def _subst(text: str, mapping: dict[str, str]) -> str:
    out = text
    for key, value in mapping.items():
        out = out.replace(key, value)
    return out


if __name__ == "__main__":
    unittest.main()
