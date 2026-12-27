"""FastAPI product service: ``uvicorn api.main:app``.

Environment: ``MONGO_URI``, ``MONGO_DATABASE``, ``QUALITY_MONGO_DATABASE``,
``QUALITY_REPORT_DIR`` (prepared comparison reports) and ``API_DEMO_MODE=1`` to
serve clearly labeled synthetic data instead of any database.
"""

import logging
import os
from collections.abc import Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Literal

from fastapi import Depends, FastAPI, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime
from starlette.exceptions import HTTPException

from api import cursors
from api import schemas as s
from api.errors import ApiError, Conflict, InvalidRequest, NotFound
from api.reports import ReportRepository
from api.repository import MongoRepository, ProductRepository
from database.fusion import fuse_hours, source_shares

log = logging.getLogger("api")
MAX_WINDOW = timedelta(days=90)
HOUR = timedelta(hours=1)
NO_LAG = "serving rows do not record a processing time"

Identifier = Annotated[str, Path(min_length=1, max_length=128)]
Limit = Annotated[int, Query(ge=1, le=1000)]
Cursor = Annotated[str | None, Query(max_length=cursors.MAX_CURSOR_LENGTH)]
Text = Annotated[str | None, Query(min_length=1, max_length=128)]
ERRORS: dict[int | str, dict[str, Any]] = {
    code: {"model": s.ErrorResponse} for code in (400, 404, 409, 422, 503)}


def _error(status: int, code: str, message: str, details: list | None = None) -> JSONResponse:
    return JSONResponse({"error": {"code": code, "message": message, "details": details or []}},
                        status_code=status)


class ScopeContext:
    """Validated ``scope``/``run_id``; experiment reads never fall back to live."""

    def __init__(self, scope: s.Scope, run_id: Text = None):
        if scope == "experiment" and not run_id:
            raise InvalidRequest("run_id is required for scope=experiment", code="run_id_required")
        if scope == "live" and run_id:
            raise InvalidRequest("run_id is only valid for scope=experiment", code="run_id_not_allowed")
        self.scope, self.run_id = scope, run_id

    def arguments(self) -> dict[str, Any]:
        return {"scope": self.scope, "run_id": self.run_id}


ScopeParam = Annotated[ScopeContext, Depends()]


def _utc(value: datetime, name: str) -> datetime:
    if not 2000 <= value.year <= 2100:
        raise InvalidRequest(f"{name} is outside 2000-2100", code="invalid_window")
    return value.astimezone(timezone.utc)


def _window(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    start, end = _utc(start, "start"), _utc(end, "end")
    if not start < end:
        raise InvalidRequest("start must be before end", code="invalid_window")
    if end - start > MAX_WINDOW:
        raise InvalidRequest("the window must be at most 90 days", code="invalid_window")
    return start, end


def _when(value: Any) -> datetime | None:
    """A row time as an aware datetime; rows may hold datetimes or ISO text."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value if isinstance(value, datetime) and value.tzinfo else None


def _only(values: Iterable[Any]) -> Any:
    found = {value for value in values if value is not None}
    return found.pop() if len(found) == 1 else None


def create_app(repository: ProductRepository | None = None, reports: Any = None,
               clock: Callable[[], datetime] | None = None,
               environ: Mapping[str, str] | None = None) -> FastAPI:
    environ = os.environ if environ is None else environ
    clock = clock or (lambda: datetime.now(timezone.utc))
    if repository is None and environ.get("API_DEMO_MODE", "").lower() in ("1", "true"):
        from api.demo import DemoRepository

        log.warning("DEMO MODE: serving synthetic data; no database is read")
        repository = DemoRepository(now=clock())
        reports = repository.reports
    repo: ProductRepository = repository if repository is not None else MongoRepository({})
    reports = reports or ReportRepository(environ.get("QUALITY_REPORT_DIR"))

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        nonlocal repo
        if repository is not None:
            yield
            return

        previous_repo = repo
        mongo_repo = MongoRepository.from_environment(environ)
        repo = mongo_repo
        try:
            yield
        finally:
            repo = previous_repo
            mongo_repo.close()

    app = FastAPI(title="Urban air quality product API", version="1.0.0",
                  openapi_url="/api/v1/openapi.json", docs_url="/api/docs", redoc_url=None,
                  lifespan=lifespan)

    # --- Errors -----------------------------------------------------------

    @app.exception_handler(ApiError)
    def on_api_error(_: Request, error: ApiError) -> JSONResponse:
        if error.status >= 500:
            log.warning("%s: %s", error.code, error.message, exc_info=error.__cause__)
        return _error(error.status, error.code, error.message)

    @app.exception_handler(RequestValidationError)
    def on_invalid(_: Request, error: RequestValidationError) -> JSONResponse:
        # Only location and message: the rejected input is not echoed back.
        return _error(422, "validation_error", "request parameters are invalid", [
            {"location": ".".join(map(str, item["loc"])), "message": str(item["msg"])}
            for item in error.errors()])

    @app.exception_handler(HTTPException)
    def on_http(_: Request, error: HTTPException) -> JSONResponse:
        code = {404: "not_found", 405: "method_not_allowed"}.get(error.status_code, "http_error")
        return _error(error.status_code, code, code.replace("_", " "))

    @app.exception_handler(Exception)
    def on_failure(_: Request, error: Exception) -> JSONResponse:
        log.error("unhandled error", exc_info=error)
        return _error(500, "internal_error", "the request could not be completed")

    # --- Shared response parts --------------------------------------------

    def run_ref(context: ScopeContext) -> dict[str, Any] | None:
        if context.run_id is None:
            return None
        info = repo.run_info(run_id=context.run_id) or _run_from_report(reports, context.run_id)
        if info is None:
            return {"run_id": context.run_id,
                    "metadata_reason": "no run metadata is registered for this run"}
        return {"run_id": context.run_id,
                **{k: info.get(k) for k in ("mode", "comparison_id", "snapshot_id")}}

    def meta(context: ScopeContext | None, status: str = "ready", **fields: Any) -> dict[str, Any]:
        return {"demo": repo.demo, "generated_at": clock(), "status": status,
                "scope": context.scope if context else None,
                "run": run_ref(context) if context else None, **fields}

    def paged(route: str, filters: dict[str, Any], cursor: str | None, limit: int,
              read: Callable[..., dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]]:
        after, generation = cursors.decode(cursor, route, filters) if cursor else (None, None)
        try:
            result = read(after=after, limit=limit)
        except ValueError as error:
            if cursor:  # a well-formed cursor with an impossible sort key
                raise InvalidRequest("cursor is malformed", code="invalid_cursor") from error
            raise
        if cursor:
            cursors.check_generation(generation, result.get("generation_id"))
        token = None
        if result.get("next_after") is not None:
            token = cursors.encode(route, filters, after=result["next_after"],
                                   generation=result.get("generation_id"))
        return result, {"limit": limit, "next_cursor": token}

    def products(result: Mapping[str, Any], rows: list[Mapping[str, Any]]) -> dict[str, Any]:
        return {
            "status": result["status"],
            "reason": result.get("reason") or _status_reason(result["status"]),
            "generation_id": result.get("generation_id"),
            "cutoff_id": result.get("cutoff_id"),
            "rule_version": _only(row.get("rule_version") for row in rows),
            "execution": sorted({row["execution"] for row in rows if row.get("execution")}),
            "processing_lag_reason": NO_LAG,
        }

    def age(moment: datetime | None, missing: str) -> dict[str, Any]:
        if moment is None:
            return {"source_age_reason": missing}
        seconds = (clock() - moment).total_seconds()
        if seconds < 0:
            return {"source_age_reason": "the newest source time is in the future"}
        return {"source_age_seconds": seconds}

    def pm25_age(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        ends = [_when(row["hour_start"]) for row in rows if row.get("observation_count")]
        return age(max(e for e in ends if e) + HOUR if any(ends) else None,
                   "no observation in this response")

    # --- Health -----------------------------------------------------------

    @app.get("/health/live")
    def live() -> dict[str, str]:
        return {"status": "alive"}

    @app.get("/health/ready", responses={503: {"description": "A required dependency is missing"}})
    def ready() -> JSONResponse:
        checks = repo.readiness()
        required = all(c["ok"] for name, c in checks.items() if not name.startswith("experiment"))
        status = "unavailable" if not required else (
            "ready" if all(c["ok"] for c in checks.values()) else "degraded")
        return JSONResponse({"status": status, "demo": repo.demo, "checks": checks},
                            status_code=200 if required else 503)

    # --- Stations ---------------------------------------------------------

    @app.get("/api/v1/stations", response_model=s.StationsResponse, responses=ERRORS)
    def stations(context: ScopeParam,
                 country: Annotated[str | None, Query(pattern="^[A-Z]{2}$")] = None,
                 query: Text = None, limit: Limit = 100, cursor: Cursor = None):
        filters = {**context.arguments(), "country": country, "query": query}
        result, page = paged("stations", filters, cursor, limit,
                             lambda **p: repo.stations(**filters, **p))
        return {"meta": meta(context, result["status"], reason=result.get("reason")),
                "data": result["rows"], "page": page}

    @app.get("/api/v1/stations/{station_id}/latest", response_model=s.LatestResponse, responses=ERRORS)
    def latest(station_id: Identifier, context: ScopeParam):
        repo.station(**context.arguments(), station_id=station_id)
        result = repo.latest(**context.arguments(), station_id=station_id)
        rows = [r for r in (result["latest_observation"], result["latest_usable"]) if r]
        observed = result["latest_observation"]
        times = [_when(r["hour_start"]) for r in rows]
        return {
            "meta": meta(context, **{
                **products(result, rows),
                "generation_id": _only(r.get("generation_id") for r in rows)},
                **pm25_age([observed] if observed else []),
                event_time_start=min(times, default=None),
                event_time_end=max(times) + HOUR if times else None),
            "data": result,
        }

    @app.get("/api/v1/stations/{station_id}/history", response_model=s.HistoryResponse, responses=ERRORS)
    def history(station_id: Identifier, context: ScopeParam, start: AwareDatetime, end: AwareDatetime,
                limit: Limit = 200, cursor: Cursor = None):
        start, end = _window(start, end)
        repo.station(**context.arguments(), station_id=station_id)
        filters = {**context.arguments(), "station_id": station_id, "start": start, "end": end}
        result, page = paged("history", filters, cursor, limit, lambda **p: repo.history(**filters, **p))
        return {"meta": meta(context, **products(result, result["rows"]), **pm25_age(result["rows"]),
                             event_time_start=start, event_time_end=end),
                "data": result["rows"], "page": page}

    @app.get("/api/v1/cities/{location_id}/history", response_model=s.CityHistoryResponse,
             responses=ERRORS)
    def city_history(location_id: Identifier, context: ScopeParam, start: AwareDatetime,
                     end: AwareDatetime):
        """One series per city grid point: openaq > waqi > open-meteo-aq for each hour."""
        start, end = _window(start, end)
        members = repo.city_members(**context.arguments(), location_id=location_id)
        if not members:
            raise NotFound("no station is linked to this location", code="unknown_location")
        rows, statuses = [], []
        for station_id in members:
            after = None
            while True:
                result = repo.history(**context.arguments(), station_id=station_id, start=start,
                                      end=end, limit=1000, after=after)
                rows.extend(result["rows"])
                statuses.append(result)
                after = result.get("next_after")
                if after is None:
                    break
        fused = fuse_hours(rows, location_id=location_id)
        status = next((r["status"] for r in statuses if r["status"] != "ready"),
                      "ready" if fused else "empty")
        return {"meta": meta(context, **products({"status": status}, fused),
                             **pm25_age(fused), event_time_start=start, event_time_end=end),
                "data": {"location_id": location_id, "members": members,
                         "source_hours": source_shares(fused), "rows": fused}}

    # --- Weather ----------------------------------------------------------

    @app.get("/api/v1/weather", response_model=s.WeatherResponse, responses=ERRORS)
    def weather(context: ScopeParam, location_id: Annotated[str, Query(min_length=1, max_length=128)],
                start: AwareDatetime, end: AwareDatetime, model: Text = None,
                available_before: AwareDatetime | None = None,
                limit: Limit = 200, cursor: Cursor = None):
        start, end = _window(start, end)
        if available_before is not None:
            available_before = _utc(available_before, "available_before")
        filters = {**context.arguments(), "location_id": location_id, "start": start, "end": end,
                   "model": model, "available_before": available_before}
        result, page = paged("weather", filters, cursor, limit, lambda **p: repo.weather(**filters, **p))
        rows, fetched = [], []
        for row in result["rows"]:
            available, valid = _when(row.get("available_at")), _when(row["valid_time"])
            if available:
                fetched.append(available)
            rows.append({**row, "lead_time_seconds":
                         (valid - available).total_seconds() if available and valid else None})
        # Age of the fetch. A future valid time is a lead time, not freshness.
        return {"meta": meta(context, **products(result, rows),
                             **age(max(fetched, default=None), "no recorded fetch time"),
                             event_time_start=start, event_time_end=end),
                "data": rows, "page": page}

    # --- Quality ----------------------------------------------------------

    @app.get("/api/v1/quality/summary", response_model=s.QualitySummaryResponse, responses=ERRORS)
    def quality_summary(context: ScopeParam, start: AwareDatetime | None = None,
                        end: AwareDatetime | None = None, domain: s.Domain | None = None):
        if (start is None) != (end is None):
            raise InvalidRequest("give both start and end, or neither", code="invalid_window")
        if start is not None and end is not None:
            start, end = _window(start, end)
        result = repo.quality_summary(**context.arguments(), start=start, end=end, domain=domain)
        return {"meta": meta(context, **{**products(result, []), "rule_version": result.get("rule_version")},
                             event_time_start=start, event_time_end=end),
                "data": {"domains": result["domains"]}}

    @app.get("/api/v1/quality/records", response_model=s.QualityRecordsResponse, responses=ERRORS)
    def quality_records(context: ScopeParam, domain: s.Domain | None = None,
                        kind: Literal["repair", "quarantine", "flag"] | None = None,
                        reason: Text = None, rule_version: Text = None,
                        limit: Limit = 50, cursor: Cursor = None):
        filters = {**context.arguments(), "domain": domain, "kind": kind, "reason": reason,
                   "rule_version": rule_version}
        result, page = paged("quality_records", filters, cursor, limit,
                             lambda **p: repo.quality_records(**filters, **p))
        return {"meta": meta(context, result["status"], reason=result.get("reason"),
                             rule_version=result.get("rule_version")),
                "data": result["rows"], "page": page}

    # --- Comparison reports (separate repository) -------------------------

    @app.get("/api/v1/comparisons", response_model=s.ComparisonsResponse, responses=ERRORS)
    def comparisons():
        items = reports.list()
        return {"meta": meta(None, "ready" if items else "empty",
                             reason=None if items else "no comparison report has been prepared"),
                "data": items}

    @app.get("/api/v1/comparisons/{comparison_id}", response_model=s.ComparisonResponse, responses=ERRORS)
    def comparison(comparison_id: Identifier, rule_version: Text = None):
        report = reports.get(comparison_id)
        if rule_version and rule_version != report["rule_version"]:
            raise Conflict("the comparison used another rule version", code="rule_version_mismatch")
        return {"meta": meta(None, rule_version=report["rule_version"]), "data": report}

    # --- Forecasts (P7) -----------------------------------------------------

    @app.get("/api/v1/forecasts", response_model=s.ForecastsResponse, responses=ERRORS)
    def forecasts(context: ScopeParam, station_id: Annotated[str, Query(min_length=1, max_length=128)],
                  origin: AwareDatetime | None = None,
                  horizon: Annotated[int | None, Query(ge=1, le=24)] = None, model: Text = None):
        repo.station(**context.arguments(), station_id=station_id)
        result = repo.forecasts(**context.arguments(), station_id=station_id,
                                origin=None if origin is None else _utc(origin, "origin"),
                                horizon=horizon, model=model)
        return {"meta": meta(context, result["status"], reason=result.get("reason")),
                "data": result["rows"]}

    @app.get("/api/v1/forecasts/stations", response_model=s.ForecastStationsResponse,
             responses=ERRORS)
    def forecast_stations(context: ScopeParam):
        """Station ids the served model has predictions for."""
        result = repo.forecast_stations(**context.arguments())
        return {"meta": meta(context, result["status"], reason=result.get("reason")),
                "data": result["rows"]}

    @app.get("/api/v1/models/{model_id}/metrics", response_model=s.ModelMetricsResponse, responses=ERRORS)
    def model_metrics(model_id: Identifier):
        # The held-out test split; validation numbers stay in the model card.
        result = repo.model_metrics(model_id=model_id, split="test")
        return {"meta": meta(None, result["status"], reason=result.get("reason")),
                "data": result["data"]}

    # --- Demo walkthrough: these routes exist only in demo mode -----------

    if repo.demo:
        @app.get("/api/v1/demo", include_in_schema=False)
        def demo_state():
            return repo.demo_state()  # type: ignore[attr-defined]

        @app.post("/api/v1/demo/advance", include_in_schema=False)
        def demo_advance():
            repo.advance()  # type: ignore[attr-defined]
            return repo.demo_state()  # type: ignore[attr-defined]

    return app


def _status_reason(status: str) -> str | None:
    return {
        "empty": "no data in the requested window",
        "stale": "the newest data is older than expected",
        "recomputing": "newer input arrived and affected values are being recomputed",
        "unavailable": "no product has been published for this request",
        "failed": "the last processing run failed",
    }.get(status)


def _run_from_report(reports: Any, run_id: str) -> dict[str, Any] | None:
    """Mode and comparison of a paired run, from its prepared report if there is one."""
    comparison_id, _, mode = run_id.rpartition("-")
    if mode not in ("normal", "noisy"):
        return None
    try:
        report = reports.get(comparison_id)
    except ApiError:
        return None
    if ((report.get("runs") or {}).get(mode) or {}).get("run_id") != run_id:
        return None
    return {"mode": mode, "comparison_id": comparison_id, "snapshot_id": report.get("snapshot_id")}


app = create_app()
