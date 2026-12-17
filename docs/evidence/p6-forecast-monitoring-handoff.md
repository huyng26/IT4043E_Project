# Forecast UI and serving monitoring handoff

Implementation started from `main` at `1e8a32e`. Verification recorded on
2026-12-17 with synthetic application data.

## What changed

- The Forecast tab renders the station's 24-hour PM2.5 chart and table, forecast
  origin, input cutoff and serving policy. A real zero remains a prediction.
  Missing hours remain visible as gaps, and a row's status explains when it is
  stale or unavailable.
- Model performance loads separately from predictions. It shows held-out MAE,
  RMSE and sample counts by horizon. Error bars share a scale and compare only
  rows scored on identical targets.
- Grafana's Serving readiness panel compares ready and desired replicas for the
  FastAPI and dashboard Deployments. The pipeline exporter reads the live speed
  job's current v2 checkpoint.

## Validation

| Check | Observed result |
| --- | --- |
| `npm run check`, `npm test`, `npm run build` in `dashboard/` | TypeScript and build passed; 25 tests passed |
| `python -m streaming.replay --strict data/sample_measurements.jsonl` | Passed |
| `python -m unittest discover -s tests -q` with the collector, API and deploy extras | 632 discovered, 597 passed, 35 optional-service or Spark checks skipped |
| `python -m unittest discover -s tests -p test_deploy.py -q` | 52 passed |
| Parse all Grafana PromQL expressions | 19 queries across 17 panels parsed |
| Chromium with Vite preview and a seeded in-memory FastAPI app | 1,280 px and 375 px passed: prediction gaps, metrics, keyboard navigation, station without predictions, and no horizontal page overflow |

The station-picker follow-up covers searches beyond the first 1,000 stations
and clearing a query with the keyboard. TypeScript, the production build, and
all 28 dashboard tests passed. The Python suite with the collector, API and
deploy extras discovered 645 tests and skipped 35 optional-service or Spark
checks. The station-picker checks used simulated API responses.

## Compatibility and remaining checks

The existing forecast and model metrics API shapes and MongoDB schemas are
unchanged. The implementation does not publish a trained model or change the
Spark job's checkpoint. The monitoring change only aligns the exporter's reader
with the existing checkpoint.

Repeat the Forecast checks with a registered P7 model on the target cluster, then
confirm that Grafana's replica counts agree with `kubectl get deployments` and
that the speed lag series appears after a v2 micro-batch commits. No K3s,
Prometheus, or real-history forecasting run was performed for this handoff.
