"""Separate repository for prepared normal/noisy comparison reports (P6.4).

Reads only ``<QUALITY_REPORT_DIR>/<comparison id>.json``. A file is either a
report made by ``python -m api.report_builder`` or a plain copy of a P2
``evaluator/evaluation.json``. It never reads run directories, evaluator
manifests or a database, and every field returned is on an explicit allowlist:
per-delivery examples and labels from the evaluator are dropped.
"""

import json
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from api.errors import Conflict, NotFound, Unavailable

REPORT_KIND = "comparison-report"
REPORT_VERSION = 1
EVALUATION_VERSION = "evaluation-v2"
MAX_REPORT_BYTES = 16 * 1024 * 1024
MAX_REPORTS = 200
ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")

EVALUATION_FIELDS = (
    "evaluation_version", "value_tolerance", "checks", "faults", "faulted_deliveries",
    "weather_variables", "repair_accuracy", "control_false_positives", "duplicates",
    "corrections", "omitted_groups", "coverage", "aggregate_error", "warnings",
)
REPORT_FIELDS = ("synthetic", "snapshot_id", "seed", "profile", "injector_version", "runs",
                 "corruption", "natural_defects", "series", "series_reason", "examples")


def public_evaluation(evaluation: Mapping[str, Any]) -> dict[str, Any]:
    return {field: evaluation.get(field) for field in EVALUATION_FIELDS}


class ReportRepository:
    def __init__(self, root: str | os.PathLike[str] | None):
        self._root = None if not root else Path(root)

    def _directory(self) -> Path:
        if self._root is None:
            raise Unavailable("comparison reports are not configured (QUALITY_REPORT_DIR)",
                              code="reports_unavailable")
        if not self._root.is_dir():
            raise Unavailable("the comparison report directory is not available",
                              code="reports_unavailable")
        return self._root.resolve()

    def list(self) -> list[dict[str, Any]]:
        """Bounded summaries of the readable reports."""
        items = []
        names = sorted(p.stem for p in self._directory().glob("*.json"))
        for name in names[:MAX_REPORTS]:
            try:
                report = self.get(name)
            except (NotFound, Conflict):
                continue
            items.append({key: report.get(key) for key in
                          ("comparison_id", "rule_version", "profile", "synthetic", "runs")})
        return items

    def get(self, comparison_id: str) -> dict[str, Any]:
        root = self._directory()
        missing = NotFound("unknown comparison", code="unknown_comparison")
        if not ID_PATTERN.fullmatch(comparison_id):
            raise missing
        path = (root / f"{comparison_id}.json").resolve()
        # resolve() follows symbolic links: links inside root (e.g. K8s ConfigMap ..data/)
        # are allowed, while links escaping root fail here.
        if not path.is_relative_to(root) or not path.is_file():
            raise missing
        try:
            if path.stat().st_size > MAX_REPORT_BYTES:
                raise Conflict("the comparison report is too large", code="invalid_report")
            document = json.loads(path.read_text(encoding="utf-8"))
        except OSError as error:
            raise Unavailable("the comparison report could not be read",
                              code="reports_unavailable") from error
        except ValueError as error:
            raise Conflict("the comparison report is not valid JSON", code="invalid_report") from error
        return _public(document, comparison_id)


def _public(document: Any, comparison_id: str) -> dict[str, Any]:
    if not isinstance(document, dict):
        raise Conflict("the comparison report is not an object", code="invalid_report")
    built = document.get("kind") == REPORT_KIND
    evaluation = document.get("evaluation") if built else document
    if built and document.get("report_version") != REPORT_VERSION:
        raise Conflict("unsupported report version", code="incompatible_report")
    if not isinstance(evaluation, dict) or evaluation.get("evaluation_version") != EVALUATION_VERSION:
        raise Conflict("unsupported evaluation version", code="incompatible_report")
    if document.get("comparison_id") != comparison_id:
        raise Conflict("the report belongs to another comparison", code="incompatible_report")
    report: dict[str, Any] = {field: None for field in REPORT_FIELDS}
    report.update(series=[], examples=[],
                  series_reason="this report has aggregate metrics only")
    # A plain evaluation's "examples" hold delivery IDs and labels: only copy its header.
    allowed = REPORT_FIELDS if built else ("seed", "profile", "injector_version")
    report.update({f: document[f] for f in allowed if f in document})
    return {**report, "comparison_id": comparison_id,
            "rule_version": document.get("rule_version"),
            "evaluation": public_evaluation(evaluation)}
