"""Regenerate the checked-in API contract fixtures: ``python -m api.fixtures``.

Writes ``openapi.json`` and one synthetic example response per route, from demo
data at a fixed clock, to ``tests/fixtures/api``. Needs the ``api`` extra and httpx.
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

NOW = datetime(2026, 3, 1, 12, 20, tzinfo=timezone.utc)
DIRECTORY = Path(__file__).parent.parent / "tests" / "fixtures" / "api"
WINDOW = "start=2026-03-01T04:00:00Z&end=2026-03-01T08:00:00Z"


def client():
    from fastapi.testclient import TestClient

    from api.demo import DemoRepository
    from api.main import create_app

    repository = DemoRepository(now=NOW)
    return TestClient(create_app(repository, repository.reports, clock=lambda: NOW))


def paths(api: Any) -> dict[str, str]:
    """Example name -> URL."""
    comparison = api.get("/api/v1/comparisons").json()["data"][0]["comparison_id"]
    experiment = f"scope=experiment&run_id={comparison}-noisy"
    return {
        "stations": "/api/v1/stations?scope=live&limit=2",
        "latest": "/api/v1/stations/demo:1/latest?scope=live",
        "history": f"/api/v1/stations/demo:1/history?scope=live&{WINDOW}&limit=2",
        "weather": f"/api/v1/weather?scope=live&location_id=demo-grid:1&{WINDOW}&limit=1",
        "quality-summary": f"/api/v1/quality/summary?{experiment}",
        "quality-records": f"/api/v1/quality/records?{experiment}&kind=repair&limit=2",
        "comparisons": "/api/v1/comparisons",
        "forecasts": "/api/v1/forecasts?scope=live&station_id=demo:1",
        "model-metrics": "/api/v1/models/example/metrics",
        "error": f"/api/v1/stations/unknown/history?scope=live&{WINDOW}",
    }


def build() -> dict[str, Any]:
    api = client()
    examples = {name: {"request": url, "response": api.get(url).json()}
                for name, url in paths(api).items()}
    return {"openapi.json": api.app.openapi(), "examples.json": examples}


def main() -> int:
    DIRECTORY.mkdir(parents=True, exist_ok=True)
    for name, content in build().items():
        (DIRECTORY / name).write_text(
            json.dumps(content, indent=1, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
