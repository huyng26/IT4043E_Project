"""Manifest-free local processing of one paired run (normal or noisy) (P2.7).

Inputs are only the processor-safe ``run.json`` (comparison/run IDs, exact
topics, rule and warning versions) and that mode's ``replay.jsonl``. This module
must not import the paired builder or evaluator, and it never opens the
``evaluator/`` directory, so fault labels and expected answers cannot leak into
decisions. ``tests/test_quality_paired.py`` checks both boundaries.

Results document::

    {"schema_version": 2, "kind": "paired", "mode": ..., "comparison_id": ...,
     "run_id": ..., "rule_version": ..., "input": {"sha256": ..., "deliveries": n},
     "decisions": [{"key": <delivery id>, "original_topic": ..., "decision": {...}}],
     "warnings": {...}}

A retried delivery (same ID, same payload) is decided once; the same delivery ID
with a different payload is a conflict and stops processing.
"""

import hashlib
import json
from pathlib import Path
from typing import Any

from streaming.quality.contracts_v2 import (
    MODE_TOPICS,
    decode_wrapper_v2_payload,
    validate_decision_v2,
)
from streaming.quality.rules_v2 import evaluate_payload_v2, select_current_v2
from streaming.quality.warnings import compute_warnings

RESULTS_V2_SCHEMA_VERSION = 2


def load_run_info(run_dir: Path) -> dict[str, Any]:
    info = json.loads((Path(run_dir) / "run.json").read_text(encoding="utf-8"))
    if info.get("schema_version") != 2 or set(info.get("runs", {})) != set(MODE_TOPICS):
        raise ValueError("run.json is not a paired run description")
    return info


def process_replay_v2(
    replay_path: Path, *, mode: str, run_id: str, comparison_id: str,
    rule_version: str, warning_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Decide every wrapper of one run and attach advisory warnings."""
    data = Path(replay_path).read_bytes()
    topic = MODE_TOPICS[mode]
    decisions: list[dict[str, Any]] = []
    seen: dict[str, str] = {}
    for number, line in enumerate(data.splitlines(), 1):
        if not line.strip():
            continue
        try:
            wrapper = json.loads(line)
            payload = decode_wrapper_v2_payload(wrapper, topic=topic, run_id=run_id)
        except ValueError as error:
            raise ValueError(f"{replay_path}:{number}: transport rejection: {error}") from error
        if wrapper["comparison_id"] != comparison_id:
            raise ValueError(f"{replay_path}:{number}: wrapper belongs to another comparison")
        delivery = wrapper["delivery_id"]
        if delivery in seen:
            if seen[delivery] != wrapper["payload_sha256"]:
                raise ValueError(f"delivery {delivery} was replayed with different bytes")
            continue  # transport retry of the same planned delivery
        seen[delivery] = wrapper["payload_sha256"]
        decision = evaluate_payload_v2(
            payload, source_topic=wrapper["original_topic"], rule_version=rule_version
        )
        decisions.append({
            "key": delivery,
            "original_topic": wrapper["original_topic"],
            "decision": validate_decision_v2(decision),
        })
    current = select_current_v2(d["decision"] for d in decisions)
    return {
        "schema_version": RESULTS_V2_SCHEMA_VERSION,
        "kind": "paired",
        "mode": mode,
        "comparison_id": comparison_id,
        "run_id": run_id,
        "rule_version": rule_version,
        "input": {"sha256": hashlib.sha256(data).hexdigest(), "deliveries": len(decisions)},
        "decisions": decisions,
        "warnings": compute_warnings(current, warning_config),
    }


def process_run(run_dir: Path, *, mode: str) -> dict[str, Any]:
    info = load_run_info(run_dir)
    run = info["runs"][mode]
    if run["topic"] != MODE_TOPICS[mode]:
        raise ValueError("run.json topic does not match its mode")
    return process_replay_v2(
        Path(run_dir) / mode / "replay.jsonl",
        mode=mode,
        run_id=run["run_id"],
        comparison_id=info["comparison_id"],
        rule_version=info["rule_version"],
        warning_config=info["warnings"],
    )


def save_results(results: dict[str, Any], path: Path) -> None:
    Path(path).write_text(
        json.dumps(results, indent=2, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8"
    )


def load_results(path: Path, *, mode: str) -> dict[str, Any]:
    results = json.loads(Path(path).read_text(encoding="utf-8"))
    if results.get("schema_version") != RESULTS_V2_SCHEMA_VERSION or results.get("mode") != mode:
        raise ValueError(f"{path} is not a {mode} paired results document")
    for item in results["decisions"]:
        validate_decision_v2(item["decision"])
    return results
