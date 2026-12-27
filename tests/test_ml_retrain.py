"""ml.retrain and ml.compare decisions, without Spark or a cluster."""

import unittest
from datetime import UTC, datetime

from ml import retrain
from ml.compare import pick

ENV = {
    "ARCHIVE_ROOT": "hdfs://n:8020/urban-air/", "DATASET": "live", "RUN_ID": "live",
    "RULE_VERSION": "rules-v2", "DATABASE": "urban_air_quality",
    "FEATURES_ROOT": "hdfs://n:8020/urban-air/features",
    "MODELS_ROOT": "hdfs://n:8020/urban-air/models",
    "MAPPING_FILE": "hdfs://n:8020/urban-air/context/m.json",
    "ORIGINS": "2026-12-03T00:00Z/2026-12-21T07:00Z", "PM25_SOURCE": "open-meteo-aq",
}
NOW = datetime(2026, 12, 25, 19, 3, 41, tzinfo=UTC)


class FakeKube:
    def __init__(self, replicas=1, annotations=None):
        self.replicas = replicas
        self.annotations = dict(annotations or {})
        self.history = []

    def deployment(self, name):
        assert name == "spark-speed"
        return {"metadata": {"annotations": dict(self.annotations)},
                "spec": {"replicas": self.replicas}}

    def patch_deployment(self, name, body):
        assert name == "spark-speed"
        for key, value in body["metadata"]["annotations"].items():
            if value is None:
                self.annotations.pop(key, None)
            else:
                self.annotations[key] = value
        self.replicas = body["spec"]["replicas"]
        self.history.append(self.replicas)


class Steps:
    """Records each step and answers with a chosen exit status."""

    def __init__(self, kube, codes=None, served=("gbt-old", "gbt-old")):
        self.kube, self.codes, self.ran = kube, dict(codes or {}), []
        self.served = list(served)

    def step(self, name, command):
        assert self.kube.replicas == 0, f"{name} ran while the speed job was running"
        self.ran.append(name)
        if isinstance(self.codes.get(name), BaseException):
            raise self.codes[name]
        return self.codes.get(name, 0)

    def served_model(self, env):
        return self.served.pop(0) if self.served else None


def run(kube, steps):
    return retrain.retrain(ENV, kube=kube, now=NOW, workdir="/tmp/w", step=steps.step,
                           served=steps.served_model, wait=lambda *a, **k: None)


class PlanTests(unittest.TestCase):
    def test_fresh_names_and_origins_up_to_the_current_hour(self):
        plan = retrain.make_plan(ENV, NOW)
        self.assertEqual(plan.generation, "live-20261225-1903")
        self.assertEqual(plan.feature_version, "fv-live-20261225-1903")
        self.assertEqual(plan.model_id, "gbt-live-20261225-1903")
        self.assertEqual(plan.origins, "2026-12-03T00:00Z/2026-12-25T19:00Z")
        self.assertEqual(plan.products,
                         "hdfs://n:8020/urban-air/batch/live/live/rules-v2/live-20261225-1903")
        commands = retrain.commands(ENV, plan, "/tmp/w/cutoff.json")
        self.assertIn("--no-activate", commands["train"])  # compare decides what serves
        self.assertIn("--generation=live-20261225-1903", commands["recount"])
        self.assertIn("--pm25-source=open-meteo-aq", commands["features"])

    def test_refuses_an_origin_start_in_the_future(self):
        with self.assertRaises(ValueError):
            retrain.make_plan({**ENV, "ORIGINS": "2026-12-26T00:00Z/2026-12-27T00:00Z"}, NOW)


class SpeedPauseTests(unittest.TestCase):
    def test_full_run_pauses_then_restores_the_speed_job(self):
        kube = FakeKube(replicas=1)
        steps = Steps(kube, served=("gbt-old", "gbt-live-20261225-1903"))
        summary = run(kube, steps)
        self.assertEqual(steps.ran, ["cutoff", "recount", "features", "train", "compare", "predict"])
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["served_model"], "gbt-live-20261225-1903")
        self.assertEqual(kube.history, [0, 1])
        self.assertEqual(kube.annotations, {})

    def test_failed_recount_stops_early_and_still_restores(self):
        kube = FakeKube(replicas=1)
        steps = Steps(kube, codes={"recount": 3})
        summary = run(kube, steps)
        self.assertEqual(steps.ran, ["cutoff", "recount"])
        self.assertFalse(summary["ok"])
        self.assertEqual(kube.replicas, 1)

    def test_an_exception_or_deadline_still_restores(self):
        kube = FakeKube(replicas=1)
        steps = Steps(kube, codes={"features": SystemExit(143)})
        with self.assertRaises(SystemExit):
            run(kube, steps)
        self.assertEqual(kube.replicas, 1)
        self.assertEqual(kube.annotations, {})

    def test_a_killed_run_is_repaired_by_the_next_one(self):
        # The previous run died while paused: replicas 0, stored count 1.
        kube = FakeKube(replicas=0, annotations={retrain.PAUSE_ANNOTATION: "1"})
        run(kube, Steps(kube))
        self.assertEqual(kube.replicas, 1)

    def test_a_speed_job_switched_off_on_purpose_stays_off(self):
        kube = FakeKube(replicas=0)
        run(kube, Steps(kube))
        self.assertEqual(kube.replicas, 0)

    def test_too_little_history_keeps_the_served_model_and_renews_its_forecasts(self):
        kube = FakeKube()
        steps = Steps(kube, codes={"train": retrain.INSUFFICIENT_HISTORY})
        summary = run(kube, steps)
        self.assertEqual(steps.ran, ["cutoff", "recount", "features", "train", "predict"])
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["served_model"], "gbt-old")

    def test_failed_training_is_reported_but_forecasts_are_renewed(self):
        kube = FakeKube()
        steps = Steps(kube, codes={"train": 1})
        summary = run(kube, steps)
        self.assertIn("predict", steps.ran)
        self.assertNotIn("compare", steps.ran)
        self.assertFalse(summary["ok"])

    def test_nothing_to_serve_means_no_forecast_and_a_failed_run(self):
        kube = FakeKube()
        steps = Steps(kube, codes={"train": 1}, served=())
        summary = run(kube, steps)
        self.assertNotIn("predict", steps.ran)
        self.assertFalse(summary["ok"])


class WaitTests(unittest.TestCase):
    def test_waits_for_spark_pods_and_gives_up_after_the_timeout(self):
        class Busy:
            def __init__(self, counts):
                self.counts = list(counts)

            def count_pods(self, selector):
                return self.counts.pop(0)

        retrain.wait_until_idle(Busy([1, 0, 0, 0]), timeout=60, sleep=lambda s: None)
        ticks = iter(range(0, 1000, 10))
        with self.assertRaises(TimeoutError):
            retrain.wait_until_idle(Busy([1, 0] * 100), timeout=30, sleep=lambda s: None,
                                    clock=lambda: next(ticks))


class PickTests(unittest.TestCase):
    def test_the_lower_error_serves_and_ties_go_to_the_newer_model(self):
        self.assertEqual(pick(5.0, 6.0), "candidate")
        self.assertEqual(pick(6.0, 5.0), "current")
        self.assertEqual(pick(5.0, 5.0), "candidate")

    def test_an_unscorable_side_never_wins_over_a_scored_one(self):
        self.assertEqual(pick(None, 5.0), "current")
        self.assertEqual(pick(5.0, None), "candidate")
        self.assertEqual(pick(None, None), "candidate")


if __name__ == "__main__":
    unittest.main()
