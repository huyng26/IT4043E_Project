"""Static validation of the P7 ML Kubernetes manifests under deploy/k3s/jobs/ml/."""

import ast
import importlib.util
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ML_JOBS = ROOT / "deploy" / "k3s" / "jobs" / "ml"
MANIFESTS = sorted(ML_JOBS.rglob("*.yaml"))

CPU = {"m": 0.001}
MEMORY = {"Mi": 1 / 1024, "Gi": 1}


def _amount(value, units):
    text = str(value)
    for suffix, factor in units.items():
        if text.endswith(suffix):
            return float(text[: -len(suffix)]) * factor
    return float(text)


def _declared_cli_flags(module_name: str) -> set[str]:
    """Read `--flag` names from `add_argument(...)` calls via AST (no PySpark needed)."""
    path = ROOT.joinpath(*module_name.split(".")).with_suffix(".py")
    tree = ast.parse(path.read_text(encoding="utf-8"))
    flags: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr == "add_argument":
                for arg in node.args:
                    if isinstance(arg, ast.Constant) and isinstance(arg.value, str) and arg.value.startswith("--"):
                        flags.add(arg.value)
    return flags


class MlManifestTextTests(unittest.TestCase):
    """Standard-library checks so no-extras CI still inspects the ML manifests."""

    def test_expected_files_exist(self):
        expected = {
            "kustomization.yaml",
            "params/kustomization.yaml",
            "job-pipeline.yaml",
            "cronjob-predict.yaml",
            "features/kustomization.yaml",
            "features/job.yaml",
            "train/kustomization.yaml",
            "train/job.yaml",
            "predict/kustomization.yaml",
            "predict/job.yaml",
            "cronjob-retrain.yaml",
            "retrain-rbac.yaml",
        }
        present = {p.relative_to(ML_JOBS).as_posix() for p in MANIFESTS}
        self.assertTrue(expected <= present, f"missing: {sorted(expected - present)}")

    def test_no_secrets_or_forbidden_exposure(self):
        forbidden = re.compile(
            r"NodePort|LoadBalancer|externalIPs|hostPort|hostNetwork|hostPath"
            r"|kind:\s*(Secret|Ingress)\b|secretGenerator|privileged:\s*true"
        )
        for path in MANIFESTS:
            found = forbidden.findall(path.read_text(encoding="utf-8"))
            self.assertFalse(found, f"{path}: {found}")

    def test_no_parent_traversal_in_kustomizations(self):
        for path in ML_JOBS.rglob("kustomization.yaml"):
            self.assertNotIn("..", path.read_text(encoding="utf-8"), str(path))


@unittest.skipUnless(importlib.util.find_spec("yaml"), "needs PyYAML: pip install '.[deploy]'")
class MlManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import yaml

        cls.kustomizations = {
            p.relative_to(ML_JOBS).as_posix(): yaml.safe_load(p.read_text(encoding="utf-8"))
            for p in ML_JOBS.rglob("kustomization.yaml")
        }
        cls.objects = [
            obj
            for p in MANIFESTS
            if p.name != "kustomization.yaml"
            for obj in yaml.safe_load_all(p.read_text(encoding="utf-8"))
            if obj is not None
        ]
        cls.by_name = {obj["metadata"]["name"]: obj for obj in cls.objects
                       if obj["kind"] in ("Job", "CronJob")}

    def _pod_template(self, obj):
        if obj["kind"] == "CronJob":
            return obj["spec"]["jobTemplate"]["spec"]["template"]
        return obj["spec"]["template"]

    def test_namespaces_and_top_level_kustomization(self):
        for rel, doc in self.kustomizations.items():
            self.assertEqual(doc.get("namespace"), "urban-air", rel)
        top = self.kustomizations["kustomization.yaml"]
        self.assertIn("params", top["resources"])
        self.assertIn("job-pipeline.yaml", top["resources"])
        self.assertIn("cronjob-predict.yaml", top["resources"])
        self.assertIn("cronjob-retrain.yaml", top["resources"])
        self.assertIn("retrain-rbac.yaml", top["resources"])

    def test_params_configmap_contains_required_keys_and_hdfs_roots(self):
        generators = self.kustomizations["params/kustomization.yaml"]["configMapGenerator"]
        (ml_params,) = [g for g in generators if g["name"] == "ml-params"]
        literals = dict(item.split("=", 1) for item in ml_params["literals"])
        for key in (
            "FEATURE_VERSION",
            "MODEL_ID",
            "GENERATION",
            "DATASET",
            "RUN_ID",
            "RULE_VERSION",
            "DATABASE",
            "ORIGINS",
            "PM25_SOURCE",
            "VALIDATION_START",
            "TEST_START",
            "GAP_HOURS",
            "MAPPING_FILE",
            "ORIGIN",
        ):
            self.assertIn(key, literals, key)
        self.assertEqual(literals["FEATURES_ROOT"], "hdfs://hdfs-namenode:8020/urban-air/features")
        self.assertEqual(literals["MODELS_ROOT"], "hdfs://hdfs-namenode:8020/urban-air/models")

    def test_all_jobs_and_cronjob_follow_driver_contract_and_envelope(self):
        expected_workloads = {"ml-pipeline", "ml-features", "ml-train", "ml-predict", "ml-predict-hourly",
                              "ml-retrain"}
        self.assertEqual(set(self.by_name), expected_workloads)
        for name, obj in self.by_name.items():
            template = self._pod_template(obj)
            self.assertEqual(template["metadata"]["labels"]["app.kubernetes.io/name"], name)
            pod = template["spec"]
            self.assertEqual(pod["serviceAccountName"],
                             "ml-retrain" if name == "ml-retrain" else "spark-driver", name)
            self.assertIs(pod["enableServiceLinks"], False, name)
            self.assertEqual(pod["restartPolicy"], "Never", name)
            volumes = {v["name"]: v for v in pod.get("volumes", [])}
            self.assertEqual(volumes["config"]["configMap"]["name"], "spark-config", name)

            containers = pod.get("initContainers", []) + pod["containers"]
            self.assertTrue(containers, name)
            for container in containers:
                cname = f"{name}/{container['name']}"
                self.assertEqual(container["image"], "urban-air-quality-spark-k8s:local", cname)
                self.assertEqual(container["imagePullPolicy"], "Never", cname)
                self.assertIs(container["securityContext"]["allowPrivilegeEscalation"], False, cname)

                # Within the active Spark driver envelope in docs/deployment.md (0.3 CPU, 1 GiB req, 1.5 GiB limit).
                req = container["resources"]["requests"]
                lim = container["resources"]["limits"]
                self.assertLessEqual(_amount(req["cpu"], CPU), 0.3, cname)
                self.assertLessEqual(_amount(req["memory"], MEMORY), 1.0, cname)
                self.assertLessEqual(_amount(lim["memory"], MEMORY), 1.5, cname)

                mounts = {m["name"]: m["mountPath"] for m in container.get("volumeMounts", [])}
                self.assertEqual(mounts.get("config"), "/etc/spark-k8s", cname)

                args = container["args"]
                self.assertEqual(args[0], "driver", cname)
                module_name = args[1]
                module_file = ROOT.joinpath(*module_name.split(".")).with_suffix(".py")
                self.assertTrue(module_file.is_file(), f"{cname}: missing {module_file}")
                declared = _declared_cli_flags(module_name)
                for flag_arg in args[2:]:
                    if flag_arg.startswith("--"):
                        flag = flag_arg.split("=", 1)[0]
                        self.assertIn(flag, declared, f"{cname}: unknown CLI flag {flag}")

                secrets = [s["secretRef"]["name"] for s in container.get("envFrom", []) if "secretRef" in s]
                if module_name == "ml.features":
                    self.assertEqual(secrets, [], f"{cname} should not mount Mongo secrets")
                else:
                    self.assertEqual(secrets, ["mongo-app"], cname)

    def test_pipeline_runs_stages_sequentially_and_cronjob_is_suspended(self):
        pipeline_pod = self._pod_template(self.by_name["ml-pipeline"])["spec"]
        init_modules = [c["args"][1] for c in pipeline_pod["initContainers"]]
        main_modules = [c["args"][1] for c in pipeline_pod["containers"]]
        self.assertEqual(init_modules, ["ml.features", "ml.train"])
        self.assertEqual(main_modules, ["ml.predict"])

        cron = self.by_name["ml-predict-hourly"]
        self.assertEqual(cron["kind"], "CronJob")
        self.assertIs(cron["spec"]["suspend"], True)
        self.assertEqual(cron["spec"]["concurrencyPolicy"], "Forbid")

    def test_retrain_gives_the_recount_small_partitions_and_a_larger_executor(self):
        pod = self.by_name["ml-retrain"]["spec"]["jobTemplate"]["spec"]["template"]["spec"]
        env = {e["name"]: e.get("value") for e in pod["containers"][0]["env"]}
        words = env["PYSPARK_SUBMIT_ARGS"].split()
        self.assertEqual(words[-1], "pyspark-shell")  # PySpark cannot start without it
        self.assertIn("spark.executor.memory=3g", words)
        partitions = next(w for w in words if w.startswith("spark.sql.shuffle.partitions="))
        self.assertGreaterEqual(int(partitions.split("=")[1]), 24)

    def test_retrain_runs_once_at_a_time_and_may_only_pause_the_speed_job(self):
        cron = self.by_name["ml-retrain"]
        self.assertIs(cron["spec"]["suspend"], False)
        self.assertEqual(cron["spec"]["concurrencyPolicy"], "Forbid")
        job = cron["spec"]["jobTemplate"]["spec"]
        self.assertEqual(job["backoffLimit"], 0)  # a retry would pause the speed job again
        self.assertGreater(job["activeDeadlineSeconds"], 0)
        # Long enough to kill the running step and scale spark-speed back.
        self.assertGreaterEqual(job["template"]["spec"]["terminationGracePeriodSeconds"], 30)
        rbac = [obj for obj in self.objects if obj["kind"] in ("Role", "RoleBinding", "ServiceAccount")]
        roles = {obj["metadata"]["name"]: obj for obj in rbac if obj["kind"] == "Role"}
        self.assertEqual(set(roles), {"ml-retrain-speed"})
        (rule,) = roles["ml-retrain-speed"]["rules"]
        self.assertEqual(rule["resources"], ["deployments"])
        self.assertEqual(rule["resourceNames"], ["spark-speed"])
        self.assertEqual(sorted(rule["verbs"]), ["get", "patch"])
        bound = {obj["roleRef"]["name"] for obj in rbac if obj["kind"] == "RoleBinding"
                 if obj["subjects"] == [{"kind": "ServiceAccount", "name": "ml-retrain",
                                         "namespace": "urban-air"}]}
        self.assertEqual(bound, {"ml-retrain-speed", "spark-driver"})


if __name__ == "__main__":
    unittest.main()
