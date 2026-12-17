# P6: API and comparison dashboard (code slice)

Task/commit: P6.1–P6.4 and part of P6.5, branch `feat/p6-api-dashboard`, based on
`01426c4`. Uncommitted at handoff.

**Scope:** code and tests on synthetic data. Not run: real MongoDB, the P5 resolver,
Kubernetes, real measurements. The P6 gate is **not** claimed.

## Implemented behavior

| Task | Implementation |
| --- | --- |
| P6.1 | `api/main.py`: scope/run/window validation, 90-day and 1–1000 bounds, bound cursors, sanitized errors, health. `api/repository.py`: `ProductRepository` protocol and Mongo implementation with the resolver imported on first use |
| P6.2 | All routes in [api-dashboard.md](../api-dashboard.md), plus `GET /api/v1/comparisons`. Forecast and model routes answer `unavailable` with the reason |
| P6.3 | `dashboard/`: monitoring, comparison, quality and forecast views (React and Vite; no chart library) |
| P6.4 | `api/reports.py` reads prepared reports only, with field allowlists and path checks. `api/report_builder.py` prepares them offline. Scopes use separate databases |
| P6.5 | Contract and component tests, fixtures, CI jobs, manual browser check. No automated browser test |

## Files changed

`api/`, `dashboard/`, `tests/test_api_core.py`, `tests/test_api_routes.py`,
`tests/fixtures/api/`, `pyproject.toml` (extra `api`, package list), the CI workflow
and these documents.

## Contract/rule/schema versions

New: API response schema 1, comparison report 1, cursor 1. Interfaces C and D are
used as given. Rules, injectors, wrappers and database schemas are unchanged, so no
migration is needed.

## Commands run and observed results (2026-12-07)

| Command | Result |
| --- | --- |
| Python 3.14 venv with `.[collectors]`, FastAPI, httpx: `python -m unittest discover -s tests` | 307 OK, no skips |
| System Python 3.14, no extras: `python3 -m unittest discover -s tests` | 242 OK, 19 skips |
| Python 3.11 with `.[api]` and httpx: `python -m unittest tests.test_api_core tests.test_api_routes` | 61 OK |
| `python -m streaming.replay --strict data/sample_measurements.jsonl` | Exit 0 |
| In `dashboard/`: `npm ci`, `npm run check`, `npm test`, `npm run build` | 19 tests OK, build OK |

The full suite needs `.[collectors]` whenever pymongo is installed: with `.[api]`
alone, `tests/test_pipeline_contracts.py` fails to import `requests`. The CI job for the API
therefore runs only the two API modules.

Deliberate breakage, each caught by a test: cursor binding, generation check, window
bound, experiment falling back to live, report symlink escape, bridged chart gaps,
stale response after switching. A test also found a real leak while building:
per-delivery examples in a plain evaluation copy. It is fixed.

Both images were built. In isolated memory-limited containers, the dashboard served
pages and proxied to a demo API, and an API without MongoDB answered 503 on
readiness. Each view was checked in demo mode, in a browser.

### API reliability follow-up (2026-12-17)

Regression tests cover MongoDB client startup and shutdown, invalid database
names, PM2.5 stations without weather, and city searches in demo mode. Python
with the collector, API, and deploy extras passed 614 tests with 35 skips.
Strict replay, the dashboard type check and build, and all 28 dashboard tests
passed. A smoke check with the PyMongo driver confirmed that an invalid database
name returns a readiness error while the process stays live. These checks ran
without a MongoDB deployment.

## Evidence paths

Screenshots, ignored by git: `data/outputs/evidence/p6/*.png`.

## Known limitations

- P5's resolver was not exercised; its errors are matched by class name.
- An experiment database has no station catalog yet, so the dashboard cannot list
  its stations in real mode.
- Processing lag is always unknown: resolver rows have no processing time.
- Station choice is a list, not a map. There is no login.
- A narrow screen was checked only at 500 px, on the comparison view. No screen
  reader or automated accessibility audit was run.

Documentation updated: api-dashboard.md, current-state.md, implementation-plan.md.

Next bounded task: after P5 merges, run the API against a seeded real MongoDB with a
published generation, then repeat the four view checks.
