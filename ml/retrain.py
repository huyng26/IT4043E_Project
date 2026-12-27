"""Scheduled retraining: recount, retrain, keep the better model, renew the forecasts.

One run, in order:

1. Pause the speed job. On the single-node cluster one Spark application (driver and one
   executor) reserves almost all CPU, so the speed job and a batch job cannot run at once.
   New records wait in Kafka (7-day retention) and the speed job continues from its own
   checkpoint afterwards; nothing is skipped.
2. Batch recount of everything archived so far (``streaming.quality_batch``), made active.
3. Features and a new model with fresh names (``ml.features``, ``ml.train --no-activate``).
4. ``ml.compare``: serve the new model only if it beats the served one on the same hours.
5. Forecasts from the served model and the new recount (``ml.predict``).
6. Restore the speed job, always: also after a failed step, an exception or SIGTERM
   (the CronJob's deadline). The replica count is stored on the Deployment while paused,
   so a run that was killed outright is repaired by the next one.

Every step runs as its own process, so each Spark driver ends before the next starts.
A failed training or comparison still renews the forecasts with the served model.

    python -m ml.retrain [--dry-run]

Parameters come from the ``ml-params`` and ``app-config`` ConfigMaps (environment).
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

PAUSE_ANNOTATION = "urban-air/retrain-paused-replicas"
SPEED_DEPLOYMENT = "spark-speed"
SPEED_PODS = "app.kubernetes.io/name=spark-speed"
EXECUTOR_PODS = "spark-role=executor"
TOKEN = "/var/run/secrets/kubernetes.io/serviceaccount"
INSUFFICIENT_HISTORY = 4  # ml.train exit status


def log(event: str, **fields: Any) -> None:
    print(json.dumps({"event": event, "at": datetime.now(UTC).isoformat(timespec="seconds"),
                      **fields}, default=str), flush=True)


# --- Kubernetes ------------------------------------------------------------------------


class Kube:
    """The three Kubernetes calls this job needs, with the pod's service account."""

    def __init__(self, namespace: str, host: str | None = None) -> None:
        import ssl

        self.namespace = namespace
        self.base = host or "https://kubernetes.default.svc"
        with open(f"{TOKEN}/token", encoding="utf-8") as handle:
            self.token = handle.read().strip()
        self.context = ssl.create_default_context(cafile=f"{TOKEN}/ca.crt")

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        import urllib.request

        request = urllib.request.Request(
            f"{self.base}{path}", method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {self.token}", "Accept": "application/json",
                     "Content-Type": "application/merge-patch+json"})
        with urllib.request.urlopen(request, context=self.context, timeout=30) as response:
            return json.loads(response.read())

    def deployment(self, name: str) -> dict[str, Any]:
        return self._call("GET", f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{name}")

    def patch_deployment(self, name: str, body: dict[str, Any]) -> None:
        self._call("PATCH", f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{name}", body)

    def count_pods(self, selector: str) -> int:
        from urllib.parse import quote

        found = self._call("GET", f"/api/v1/namespaces/{self.namespace}/pods"
                                  f"?labelSelector={quote(selector)}")
        return sum(1 for pod in found.get("items", [])
                   if pod.get("status", {}).get("phase") in ("Pending", "Running"))


def pause_speed(kube: Any, name: str = SPEED_DEPLOYMENT) -> int:
    """Scale the speed job to 0 and return the count to restore.

    If an earlier run was killed while paused, its stored count wins over today's 0.
    """
    deployment = kube.deployment(name)
    stored = (deployment["metadata"].get("annotations") or {}).get(PAUSE_ANNOTATION)
    previous = int(stored) if stored is not None else int(deployment["spec"].get("replicas") or 0)
    kube.patch_deployment(name, {"metadata": {"annotations": {PAUSE_ANNOTATION: str(previous)}},
                                 "spec": {"replicas": 0}})
    return previous


def resume_speed(kube: Any, previous: int, name: str = SPEED_DEPLOYMENT) -> None:
    kube.patch_deployment(name, {"metadata": {"annotations": {PAUSE_ANNOTATION: None}},
                                 "spec": {"replicas": previous}})


def wait_until_idle(kube: Any, *, timeout: float, poll: float = 10.0,
                    clock: Callable[[], float] = time.monotonic,
                    sleep: Callable[[float], None] = time.sleep) -> None:
    """Wait until the speed driver and every Spark executor have gone."""
    deadline = clock() + timeout
    while True:
        busy = kube.count_pods(SPEED_PODS) + kube.count_pods(EXECUTOR_PODS)
        if busy == 0:
            return
        if clock() >= deadline:
            raise TimeoutError(f"{busy} Spark pods still running after {timeout:.0f} s")
        sleep(poll)


# --- Plan ------------------------------------------------------------------------------


@dataclass(frozen=True)
class Plan:
    generation: str
    feature_version: str
    model_id: str
    origins: str
    products: str
    features: str
    model_dir: str


def make_plan(env: dict[str, str], now: datetime) -> Plan:
    """Fresh, immutable names from the run time; origins from the configured start to now."""
    stamp = now.astimezone(UTC).strftime("%Y%m%d-%H%M")
    hour = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    start = env["ORIGINS"].split("/")[0]
    if datetime.fromisoformat(start) >= hour:
        raise ValueError(f"origin start {start} is not before {hour:%Y-%m-%dT%H:00Z}")
    generation = f"{env['DATASET']}-{stamp}"
    root = env["ARCHIVE_ROOT"].rstrip("/")
    feature_version = f"fv-{generation}"
    model_id = f"gbt-{generation}"
    return Plan(
        generation=generation, feature_version=feature_version, model_id=model_id,
        origins=f"{start}/{hour:%Y-%m-%dT%H:00Z}",
        products=f"{root}/batch/{env['DATASET']}/{env['RUN_ID']}/{env['RULE_VERSION']}/{generation}",
        features=f"{env['FEATURES_ROOT'].rstrip('/')}/{feature_version}",
        model_dir=f"{env['MODELS_ROOT'].rstrip('/')}/{model_id}")


def commands(env: dict[str, str], plan: Plan, cutoff_file: str) -> dict[str, list[str]]:
    py = [sys.executable, "-m"]
    common = [f"--database={env['DATABASE']}", f"--scope={env['DATASET']}",
              f"--run-id={env['RUN_ID']}"]
    context = [f"--mapping-file={env['MAPPING_FILE']}",
               f"--catalog-file={env.get('CATALOG_FILE', '')}",
               f"--weather-model={env.get('WEATHER_MODEL', '')}"]
    return {
        "cutoff": py + ["streaming.archive", "cutoff", f"--root={env['ARCHIVE_ROOT']}",
                        f"--dataset={env['DATASET']}", f"--run-id={env['RUN_ID']}",
                        f"--output={cutoff_file}"],
        "recount": py + ["streaming.quality_batch", f"--archive-root={env['ARCHIVE_ROOT']}",
                         f"--cutoff-file={cutoff_file}",
                         f"--output-path={env['ARCHIVE_ROOT'].rstrip('/')}/batch",
                         f"--database={env['DATABASE']}", f"--generation={plan.generation}",
                         f"--rule-version={env['RULE_VERSION']}"],
        "features": py + ["ml.features", f"--products={plan.products}", "--targets-products=",
                          *context, f"--output={plan.features}", f"--origins={plan.origins}",
                          f"--pm25-source={env.get('PM25_SOURCE', '')}"],
        "train": py + ["ml.train", f"--features={plan.features}",
                       f"--models={env['MODELS_ROOT']}", f"--model-id={plan.model_id}",
                       f"--gap-hours={env.get('GAP_HOURS') or 24}",
                       f"--max-iter={env.get('MAX_ITER') or 40}", *common, "--no-activate"],
    }


def compare_command(env: dict[str, str], plan: Plan, current: str | None) -> list[str]:
    return [sys.executable, "-m", "ml.compare", f"--features={plan.features}",
            f"--candidate={plan.model_dir}", f"--current={current or ''}",
            f"--database={env['DATABASE']}", f"--scope={env['DATASET']}",
            f"--run-id={env['RUN_ID']}"]


def predict_command(env: dict[str, str], plan: Plan, model_id: str) -> list[str]:
    return [sys.executable, "-m", "ml.predict", f"--products={plan.products}",
            f"--mapping-file={env['MAPPING_FILE']}",
            f"--catalog-file={env.get('CATALOG_FILE', '')}",
            f"--weather-model={env.get('WEATHER_MODEL', '')}",
            f"--model-path={env['MODELS_ROOT'].rstrip('/')}/{model_id}", "--origin=latest",
            f"--database={env['DATABASE']}", f"--scope={env['DATASET']}",
            f"--run-id={env['RUN_ID']}"]


def served_model_id(env: dict[str, str]) -> str | None:
    from database import MongoDB
    from database import forecasts as store

    with MongoDB(env.get("MONGO_URI"), env["DATABASE"]) as repository:
        found = store.served_model(repository.db, env["DATASET"], env["RUN_ID"])
    return found["model_id"] if found else None


# --- Run -------------------------------------------------------------------------------


def run_step(name: str, command: Sequence[str]) -> int:
    log("retrain_step_start", step=name)
    started = time.monotonic()
    code = subprocess.call(list(command))
    log("retrain_step_end", step=name, exit=code, seconds=round(time.monotonic() - started))
    return code


def retrain(env: dict[str, str], *, kube: Any, now: datetime, workdir: str,
            step: Callable[[str, Sequence[str]], int] = run_step,
            served: Callable[[dict[str, str]], str | None] = served_model_id,
            idle_timeout: float = 600.0,
            wait: Callable[..., None] = wait_until_idle) -> dict[str, Any]:
    """The whole run. Returns a summary; ``ok`` is False when any step failed."""
    plan = make_plan(env, now)
    steps = commands(env, plan, f"{workdir}/cutoff.json")
    summary: dict[str, Any] = {"plan": plan.__dict__, "ok": False, "steps": {}}
    log("retrain_plan", **plan.__dict__)
    previous = pause_speed(kube)
    summary["speed_replicas_restored"] = previous
    try:
        wait(kube, timeout=idle_timeout)
        for name in ("cutoff", "recount"):
            summary["steps"][name] = step(name, steps[name])
            if summary["steps"][name] != 0:
                return summary  # without a new recount there is nothing new to learn from
        current = served(env)
        summary["previous_model"] = current
        trained = False
        summary["steps"]["features"] = step("features", steps["features"])
        if summary["steps"]["features"] == 0:
            summary["steps"]["train"] = step("train", steps["train"])
            trained = summary["steps"]["train"] == 0
        if trained:
            current_dir = f"{env['MODELS_ROOT'].rstrip('/')}/{current}" if current else None
            summary["steps"]["compare"] = step("compare", compare_command(env, plan, current_dir))
        serving = served(env)
        summary["served_model"] = serving
        if serving:
            summary["steps"]["predict"] = step("predict", predict_command(env, plan, serving))
        # Too little history is a normal outcome for training, not a failure of the run.
        expected = {"train": (0, INSUFFICIENT_HISTORY)}
        summary["ok"] = bool(serving) and all(
            code in expected.get(name, (0,)) for name, code in summary["steps"].items())
        return summary
    finally:
        resume_speed(kube, previous)
        log("retrain_speed_resumed", replicas=previous)


def environment() -> dict[str, str]:
    keys = ("ARCHIVE_ROOT", "DATASET", "RUN_ID", "RULE_VERSION", "DATABASE", "FEATURES_ROOT",
            "MODELS_ROOT", "MAPPING_FILE", "ORIGINS")
    env = dict(os.environ)
    missing = [k for k in keys if not env.get(k)]
    if missing:
        raise SystemExit(f"missing environment: {', '.join(missing)}")
    return env


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Recount, retrain, compare and forecast.")
    result.add_argument("--namespace", default=os.getenv("POD_NAMESPACE", "urban-air"))
    result.add_argument("--workdir", default="/tmp/retrain")
    result.add_argument("--idle-timeout", type=float, default=600.0,
                        help="seconds to wait for running Spark pods to finish")
    result.add_argument("--dry-run", action="store_true", help="print the plan and stop")
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    env = environment()
    now = datetime.now(UTC)
    if args.dry_run:
        plan = make_plan(env, now)
        print(json.dumps({"plan": plan.__dict__,
                          "commands": commands(env, plan, f"{args.workdir}/cutoff.json")}, indent=2))
        return 0
    os.makedirs(args.workdir, exist_ok=True)

    def stop(signum: int, _frame: Any) -> None:  # the deadline: unwind so the speed job resumes
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, stop)
    summary = retrain(env, kube=Kube(args.namespace), now=now, workdir=args.workdir,
                      idle_timeout=args.idle_timeout)
    log("retrain_done", **summary)
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
