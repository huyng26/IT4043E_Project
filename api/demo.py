"""In-memory repository and the opt-in demo data set (``API_DEMO_MODE=1``).

Everything here is synthetic and every response says ``demo: true``. The
experiment runs are not typed in by hand: a synthetic snapshot goes through the
real P2 build/process/evaluate code at startup. The live scope is a small scripted
story whose three phases ``advance()`` steps through:

0. an hour shows 40 µg/m³ from the speed layer (provisional);
1. a newer correction arrives, so that hour is recomputing;
2. a new batch generation takes over and the hour is null, never 40 again.
"""

import hashlib
import json
import math
import tempfile
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from api.errors import Conflict, NotFound, Unavailable
from api.quality import matches, sanitize_decision
from api.repository import (
    NO_FORECAST,
    NO_PREDICTIONS,
    forecast_view,
    metrics_result,
    serving_note,
)
from models import MeasurementEvent, timestamp

HOUR = timedelta(hours=1)
UNKNOWN_CADENCE = "expected reporting cadence is unknown"


@dataclass
class Scope:
    """Everything one scope or experiment run can serve."""

    stations: list[dict[str, Any]] = field(default_factory=list)
    pm25: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    weather: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    records: list[dict[str, Any]] = field(default_factory=list)
    summary: dict[str, dict[str, Any]] = field(default_factory=dict)
    coverage: dict[str, tuple[float | None, str | None]] = field(default_factory=dict)
    statuses: dict[str, tuple[str, str]] = field(default_factory=dict)
    failing: set[str] = field(default_factory=set)
    generation_id: str | None = None
    cutoff_id: str | None = None
    rule_version: str = "rules-v2"
    run: dict[str, Any] | None = None
    # P7: stored prediction documents and model documents (see database.forecasts).
    # Empty in the demo: no model is published without real history.
    predictions: list[dict[str, Any]] = field(default_factory=list)
    models: dict[str, dict[str, Any]] = field(default_factory=dict)


class MemoryRepository:
    """A ``ProductRepository`` over plain rows, for tests and the demo."""

    demo = False

    def __init__(self, scopes: Mapping[str | None, Scope]):
        """``scopes`` maps run ID (``None`` for live) to its data."""
        self.scopes = dict(scopes)

    def _scope(self, scope: str, run_id: str | None) -> Scope:
        key = None if scope == "live" else run_id
        if (scope == "experiment" and run_id is None) or key not in self.scopes:
            raise NotFound("unknown experiment run", code="unknown_run")
        return self.scopes[key]

    def readiness(self):
        return {"memory": {"ok": True, "reason": None}}

    def run_info(self, *, run_id):
        return self.scopes[run_id].run if run_id in self.scopes else None

    def stations(self, *, scope, run_id, country, query, limit, after):
        term = (query or "").lower()
        data = self._scope(scope, run_id)
        rows = [
            s for s in sorted(data.stations, key=lambda s: s["station_id"])
            if (not country or s["country_code"] == country)
            and (not term or query == s["station_id"]
                 or any(term in (s.get(field) or "").lower() for field in ("name", "locality")))
        ]
        rows, following = _page(rows, after, limit, "station_id")
        enriched = []
        for s in rows:
            usable_rows = [
                r for r in data.pm25.get(s["station_id"], [])
                if r.get("usable") and r.get("value_ug_m3") is not None
            ]
            latest_row = max(usable_rows, key=lambda r: r["hour_start"], default=None)
            enriched.append({
                **s,
                "latest_pm25_ug_m3": latest_row["value_ug_m3"] if latest_row else None,
                "latest_pm25_at": latest_row["hour_start"] if latest_row else None,
            })
        return {"status": "ready" if enriched else "empty",
                "reason": None if enriched else "no station matches",
                "rows": enriched, "next_after": following}

    def station(self, *, scope, run_id, station_id):
        if station_id not in {s["station_id"] for s in self._scope(scope, run_id).stations}:
            raise NotFound("unknown station", code="unknown_station")

    def city_members(self, *, scope, run_id, location_id):
        return sorted(s["station_id"] for s in self._scope(scope, run_id).stations
                      if s.get("weather_location_id") == location_id)

    def _result(self, data: Scope, entity: str, rows: list[dict[str, Any]], following: str | None):
        status, reason = data.statuses.get(entity, ("ready" if rows else "empty", None))
        return {"status": status, "reason": reason, "generation_id": data.generation_id,
                "cutoff_id": data.cutoff_id, "rows": rows, "next_after": following}

    def _rows(self, scope: str, run_id: str | None, station_id: str):
        data = self._scope(scope, run_id)
        if station_id in data.failing:
            raise Unavailable("the serving layer is unavailable")
        return data, sorted(data.pm25.get(station_id, []), key=lambda r: r["key"])

    def history(self, *, scope, run_id, station_id, start, end, limit, after=None):
        data, rows = self._rows(scope, run_id, station_id)
        rows, following = _page([r for r in rows if start <= r["hour_start"] < end], after, limit)
        return self._result(data, station_id, rows, following)

    def latest(self, *, scope, run_id, station_id):
        data, rows = self._rows(scope, run_id, station_id)
        status, reason = data.statuses.get(station_id, ("ready" if rows else "empty", None))
        return {"status": status, "reason": reason,
                "latest_observation": rows[-1] if rows else None,
                "latest_usable": next((r for r in reversed(rows) if r["usable"]), None)}

    def weather(self, *, scope, run_id, location_id, start, end, limit, after=None, model=None,
                available_before=None):
        data = self._scope(scope, run_id)
        newest: dict[tuple, dict[str, Any]] = {}
        for row in data.weather.get(location_id, []):
            if (start <= row["valid_time"] < end and model in (None, row["model"])
                    and (available_before is None or row["available_at"] < available_before)):
                key = row["valid_time"], row["model"]
                if key not in newest or row["available_at"] > newest[key]["available_at"]:
                    newest[key] = row
        rows, following = _page(sorted(newest.values(), key=lambda r: r["key"]), after, limit)
        return self._result(data, location_id, rows, following)

    def quality_summary(self, *, scope, run_id, start=None, end=None, domain=None):
        data = self._scope(scope, run_id)
        domains = {}
        for name in ("pm25", "weather"):
            if domain not in (None, name):
                continue
            # A quarantined record has no trusted event time, so no window holds it.
            own = [r for r in data.records if r["domain"] == name and (
                start is None or (r["event_time"] and start <= _time(r["event_time"]) < end))]
            coverage, reason = data.coverage.get(name, (None, UNKNOWN_CADENCE))
            if start is not None:
                coverage, reason = None, "coverage is only assessed for the whole run"
            domains[name] = {
                "deliveries": len(own),
                "accepted": sum(r["disposition"] == "accepted" for r in own),
                "quarantined": sum(r["disposition"] == "quarantined" for r in own),
                "usable": sum(r["usable"] for r in own),
                "repairs": dict(Counter(a for r in own for a in r["repairs"])),
                "flags": dict(Counter(f for r in own for f in r["flags"])),
                "quarantine_reasons": dict(Counter(
                    r["reason"] for r in own if r["disposition"] == "quarantined")),
                "coverage": coverage, "coverage_reason": reason,
            }
        status = "ready" if any(d["deliveries"] for d in domains.values()) else "empty"
        return {"status": status, "generation_id": data.generation_id,
                "rule_version": data.rule_version, "domains": domains}

    def forecasts(self, *, scope, run_id, station_id, origin, horizon, model):
        data = self._scope(scope, run_id)
        served = next((m for m in data.models.values() if m.get("serving")), None)
        if model is None and served is None:
            return {"status": "unavailable", "reason": NO_FORECAST, "rows": []}
        label = model or (served["model_id"] if served["serving_policy"] == "model"
                          else "persistence:" + served["model_id"])
        rows = [d for d in data.predictions
                if d["station_id"] == station_id and d["model_id"] == label]
        when = origin or max((d["origin"] for d in rows), default=None)
        rows = sorted((d for d in rows if d["origin"] == when
                       and (horizon is None or d["horizon_hours"] == horizon)),
                      key=lambda d: d["horizon_hours"])
        if not rows:
            return {"status": "unavailable", "reason": NO_PREDICTIONS, "rows": []}
        chosen = data.models.get(label.removeprefix("persistence:")) if model else served
        return {"status": "ready", "reason": serving_note(chosen or {}),
                "rows": [forecast_view(d) for d in rows]}

    def forecast_stations(self, *, scope, run_id):
        data = self._scope(scope, run_id)
        served = next((m for m in data.models.values() if m.get("serving")), None)
        if served is None:
            return {"status": "unavailable", "reason": NO_FORECAST, "rows": []}
        label = (served["model_id"] if served["serving_policy"] == "model"
                 else "persistence:" + served["model_id"])
        rows = sorted({d["station_id"] for d in data.predictions
                       if d["model_id"] == label and d["prediction_ug_m3"] is not None})
        return {"status": "ready" if rows else "unavailable",
                "reason": serving_note(served) if rows else NO_PREDICTIONS, "rows": rows}

    def model_metrics(self, *, model_id, split):
        stored = [m for d in self.scopes.values() for m in d.models.values()]
        wanted = model_id.removeprefix("persistence:")
        for model in stored:
            if model["model_id"] == wanted:
                return metrics_result(model, wanted, split)
        if stored:
            raise NotFound("unknown model", code="unknown_model")
        return {"status": "unavailable", "reason": NO_FORECAST, "data": None}

    def quality_records(self, *, scope, run_id, domain, kind, reason, rule_version, limit, after):
        data = self._scope(scope, run_id)
        if rule_version not in (None, data.rule_version):
            raise Conflict("this run was not processed with that rule version",
                           code="rule_version_mismatch")
        rows = [r for r in sorted(data.records, key=lambda r: r["record_id"])
                if r["kinds"] and matches(r, domain=domain, kind=kind, reason=reason)]
        rows, following = _page(rows, after, limit, "record_id")
        return {"status": "ready" if rows else "empty", "rows": rows, "next_after": following,
                "rule_version": data.rule_version,
                "reason": None if rows else "no quality records match"}


def _page(rows: list[dict[str, Any]], after: str | None, limit: int, key: str = "key"):
    rows = [row for row in rows if after is None or row[key] > after]
    return rows[:limit], rows[limit - 1][key] if len(rows) > limit else None


def _time(text: str) -> datetime:
    return datetime.fromisoformat(text)


class MemoryReports:
    """Report repository over already prepared reports."""

    def __init__(self, reports: Iterable[Mapping[str, Any]]):
        from api.reports import _public

        self._reports = {r["comparison_id"]: _public(dict(r), r["comparison_id"]) for r in reports}

    def list(self):
        return [{k: r.get(k) for k in ("comparison_id", "rule_version", "profile", "synthetic", "runs")}
                for r in self._reports.values()]

    def get(self, comparison_id):
        if comparison_id not in self._reports:
            raise NotFound("unknown comparison", code="unknown_comparison")
        return self._reports[comparison_id]


# --- Scripted live story --------------------------------------------------

CORRECTED, GAPS, STALE, EMPTY, FAILING = (f"demo:{n}" for n in range(1, 6))
PHASES = (
    ("Provisional value", "One recent hour at Demo Central shows 40 µg/m³ from the speed layer."),
    ("Correction received", "The source withdrew that reading. The hour is recomputing and 40 is hidden."),
    ("Batch takeover", "A new batch generation confirms the hour as null. 40 never comes back."),
)
CORRECTION_LAG = 6  # hours before now
STATIONS = (
    (CORRECTED, "Demo Central", 21.03, 105.85, "demo-grid:1"),
    (GAPS, "Demo Riverside", 21.05, 105.88, "demo-grid:2"),
    (STALE, "Demo Airport Road", 21.21, 105.80, None),
    (EMPTY, "Demo Harbour (no data)", 20.86, 106.68, None),
    (FAILING, "Demo Offline (error)", 21.00, 105.82, None),
)


def _noise(*parts: Any) -> float:
    """Deterministic pseudo-noise in [-1, 1)."""
    digest = hashlib.sha256(json.dumps(parts).encode()).digest()
    return int.from_bytes(digest[:4], "big") / 2**31 - 1


def _pm25(number: int, hour: datetime) -> float:
    daily = math.sin((hour.hour - 3) / 24 * 2 * math.pi)
    return round(30 + 4 * number + 11 * daily + 5 * _noise(number, hour.isoformat()), 1)


def _row(station_id: str, hour: datetime, value: float | None, *, execution: str, generation: str | None,
         status: str = "ready", reason: str | None = None, coverage: float | None = 1.0,
         coverage_reason: str | None = None, count: int = 2, warnings: tuple[str, ...] = (),
         rule_version: str = "rules-v2", version: str = "1") -> dict[str, Any]:
    return {"key": timestamp(hour), "station_id": station_id, "hour_start": hour,
            "value_ug_m3": value, "usable": value is not None, "status": status, "reason": reason,
            "coverage": coverage, "coverage_reason": coverage_reason, "observation_count": count,
            "warnings": list(warnings), "execution": execution,
            "generation_id": generation if execution == "batch" else None,
            "dependency_version": version, "rule_version": rule_version}


def live_scope(now: datetime, phase: int) -> Scope:
    top = now.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    generation = "demo-gen-2" if phase == 2 else "demo-gen-1"
    covered = top - HOUR * (3 if phase == 2 else 10)  # last hour in the batch cutoff
    data = Scope(generation_id=generation, cutoff_id=f"demo-cutoff-{2 if phase == 2 else 1}")
    for identity, name, latitude, longitude, location in STATIONS:
        data.stations.append({
            "station_id": identity, "name": name, "country_code": "VN", "locality": "Demo",
            "timezone": "Asia/Ho_Chi_Minh", "latitude": latitude, "longitude": longitude,
            "weather_location_id": location})

    def execution(hour: datetime) -> str:
        return "batch" if hour <= covered else "speed"

    for number, identity in enumerate((CORRECTED, GAPS, STALE)):
        rows = []
        for back in range(24 * 7, 0, -1):
            hour = top - HOUR * back
            options: dict[str, Any] = {"execution": execution(hour), "generation": generation}
            value: float | None = _pm25(number, hour)
            if identity == CORRECTED and back == CORRECTION_LAG:
                if phase == 0:
                    value = 40.0
                elif phase == 1:
                    value = None
                    options.update(status="recomputing", reason="a newer correction is being applied",
                                   coverage=None, coverage_reason="recomputing", count=0)
                else:
                    value = None
                    options.update(reason="the source corrected this value to null", coverage=0.0,
                                   count=1, version="2")
            if identity == GAPS:
                if back in (18, 19, 20, 52):
                    continue  # no observation arrived: no row at all
                if back == 30:
                    value = None
                    options.update(reason="negative_concentration", coverage=0.0)
                if back == 12:
                    value = 142.0
                    options.update(warnings=("spike",))
            if identity == STALE:
                if back < 31:
                    continue
                options.update(coverage=None, coverage_reason=UNKNOWN_CADENCE, count=1,
                               execution="batch")
            rows.append(_row(identity, hour, value, **options))
        data.pm25[identity] = rows
    if phase == 1:
        data.statuses[CORRECTED] = ("recomputing", "a newer correction is being applied to one hour")
    data.statuses[STALE] = ("stale", "the newest observation is more than a day old")
    data.failing.add(FAILING)
    for number, location in enumerate(("demo-grid:1", "demo-grid:2")):
        data.weather[location] = [
            row for available in (top - HOUR * 30, top - HOUR * 2)
            for row in _weather_rows(location, number, top, available, generation)]
    data.records = [sanitize_decision(
        {"disposition": "quarantined", "reason": reason, "domain": domain, "detail": detail,
         "rule_version": "rules-v2"}, record_id=f"demo-live-{n}")
        for n, (domain, reason, detail) in enumerate((
            ("pm25", "invalid_json", "Unterminated string (synthetic example)"),
            ("weather", "missing_timezone", "valid_time must include a timezone")))]
    data.records += [
        sanitize_decision({"disposition": "accepted", "domain": "pm25", "usable": row["usable"],
                              "rule_version": "rules-v2",
                              "quality_flags": [row["reason"]] if row["reason"] == "negative_concentration" else [],
                              "identity": {"station_id": row["station_id"], "period_start": row["key"]},
                              "pm25": {"received_value": -3.0 if row["reason"] == "negative_concentration"
                                       else row["value_ug_m3"], "received_unit": "ug/m3",
                                       "value_ug_m3": row["value_ug_m3"]}},
                             record_id=f"demo-live-{row['station_id']}-{row['key']}")
        for rows in data.pm25.values() for row in rows]
    data.records += [
        sanitize_decision({
            "disposition": "accepted", "domain": "weather", "usable": True, "rule_version": "rules-v2",
            "identity": {"location_id": row["location_id"], "valid_time": timestamp(row["valid_time"])},
            "quality_flags": [f"{n}:{f}" for n, v in row["variables"].items() for f in v["flags"]],
            "weather": {"variables": {n: {
                "received_value": 180 if v["flags"] else v["value"], "received_unit": v["unit"],
                "canonical_value": v["value"], "canonical_unit": v["unit"], "usable": v["usable"],
                "quality_flags": v["flags"], "repair_actions": []}
                for n, v in row["variables"].items()}}},
            record_id=f"demo-live-{location}-{index}")
        for location, rows in data.weather.items() for index, row in enumerate(rows)]
    return data


def _weather_rows(location: str, number: int, top: datetime, available: datetime, generation: str):
    for ahead in range(-24 * 7, 25):
        valid = top + HOUR * ahead
        wave = math.sin((valid.hour - 2) / 24 * 2 * math.pi)
        jitter = _noise(location, valid.isoformat(), available.isoformat())
        values = {
            "temperature_2m": (round(22 + number + 5 * wave + jitter, 1), "°C"),
            "relative_humidity_2m": (round(72 - 15 * wave + 3 * jitter, 1), "%"),
            "wind_speed_10m": (round(2.6 + 1.2 * wave + 0.4 * jitter, 1), "m/s"),
        }
        variables = {name: {"value": value, "unit": unit, "usable": True, "flags": []}
                     for name, (value, unit) in values.items()}
        if number == 0 and ahead == -15:
            variables["relative_humidity_2m"] = {
                "value": None, "unit": "%", "usable": False, "flags": ["out_of_physical_range"]}
        yield {"key": f"{timestamp(valid)}|demo-model", "location_id": location, "model": "demo-model",
               "valid_time": valid, "available_at": available, "variables": variables,
               "status": "ready", "execution": "batch", "generation_id": generation,
               "dependency_version": "1", "rule_version": "rules-v2"}


# --- Experiment runs from the real P2 code over a synthetic snapshot ------

EXPERIMENT_START = datetime(2026, 1, 1, tzinfo=timezone.utc)
EXPERIMENT_HOURS = 48
EXPERIMENT_STATIONS = ("openaq:demo-1", "openaq:demo-2")


def _envelopes():
    from streaming.quality.rules_v2 import weather_hashes

    fetched = timestamp(EXPERIMENT_START + HOUR * (EXPERIMENT_HOURS + 6))
    units = {"temperature_2m": "°C", "relative_humidity_2m": "%", "wind_speed_10m": "m/s"}
    for number, station in enumerate(EXPERIMENT_STATIONS):
        for index in range(EXPERIMENT_HOURS):
            hour = EXPERIMENT_START + HOUR * index
            value = _pm25(number, hour)
            # A natural defect: the source itself reports no value for one hour.
            value = None if (number, index) == (1, 9) else value
            raw = {
                "schema_version": 1, "source": "openaq", "station_id": station,
                "sensor_id": f"demo-sensor-{number + 1}", "pollutant": "pm25", "value": value,
                "unit": "ug/m3", "period_start": timestamp(hour), "period_end": timestamp(hour + HOUR),
                "collected_at": fetched, "ingested_at": fetched, "source_flags": [],
                "raw_response_id": "demo", "provider_payload": {"value": value, "synthetic": True}}
            event = MeasurementEvent.from_dict(raw)
            yield "air_quality_raw", station, {
                **raw, "event_id": event.event_id, "revision_hash": event.revision_hash}
            wave = math.sin((hour.hour - 2) / 24 * 2 * math.pi)
            values = {"temperature_2m": round(21 + number + 5 * wave, 1),
                      "relative_humidity_2m": round(70 - 14 * wave, 1),
                      "wind_speed_10m": round(2.5 + 1.1 * wave, 1)}
            weather = {
                "schema_version": 1, "source": "open-meteo", "data_kind": "modeled_weather",
                "location_id": f"demo-grid:{number + 1}", "model": "demo-model",
                "station_ids": [station], "valid_time": timestamp(hour), "available_at": fetched,
                "collected_at": fetched, "ingested_at": fetched, "issue_time": None,
                "availability_basis": "recorded_fetch_time", "raw_response_id": "demo",
                "requested_coordinates": {"latitude": 21.0, "longitude": 105.8 + number},
                "values": values, "units": units,
                "provider_payload": {"hourly": {**values, "time": timestamp(hour)}, "synthetic": True}}
            event_id, revision, vintage = weather_hashes(
                location_id=weather["location_id"], model=weather["model"],
                valid_time=weather["valid_time"], available_at=fetched, values=values, units=units,
                provider_payload=weather["provider_payload"])
            yield "weather_raw", weather["location_id"], {
                **weather, "event_id": event_id, "revision_hash": revision, "vintage_id": vintage}


def _paired_run(directory: Path) -> Path:
    from collectors.snapshot import export_snapshot, outbox_records
    from streaming.quality.paired_run import process_run, save_results
    from streaming.quality_paired import GROUP_SCENARIOS, ROW_FAULTS, build_paired

    snapshot, run = directory / "snapshot", directory / "run"
    rows = [{"_id": f"demo-{n}", "topic": topic, "key": key, "published_at": None, "envelope": envelope}
            for n, (topic, key, envelope) in enumerate(_envelopes())]
    export_snapshot(
        outbox_records(rows, namespace="demo"), snapshot,
        catalog={"schema_version": 1, "sensors": [
            {"station_id": station, "sensor_id": f"demo-sensor-{n + 1}", "expected_period_seconds": 3600,
             "active_from": None, "active_to": None} for n, station in enumerate(EXPERIMENT_STATIONS)]},
        mappings={"schema_version": 1, "mappings": [
            {"station_id": station, "location_id": f"demo-grid:{n + 1}", "model": "demo-model"}
            for n, station in enumerate(EXPERIMENT_STATIONS)]},
        metadata={
            "code_version": "0" * 40, "catalog_version": "demo", "mapping_version": "demo",
            "window_start": timestamp(EXPERIMENT_START),
            "window_end": timestamp(EXPERIMENT_START + HOUR * EXPERIMENT_HOURS),
            "source_cutoff": {"kind": "synthetic", "reference": "api.demo"},
            "selection_criteria": "Synthetic demo data. Not real measurements.",
            "stationary_policy": "synthetic", "cadence_policy": "synthetic hourly",
            "availability_limitations": ["Synthetic demo data."]})
    build_paired(snapshot, run, config={
        "schema_version": 2, "enabled": True, "rule_version": "rules-v2",
        "experiment": {"seed": 4043, "profile": "mixed-30", "fault_types": list(ROW_FAULTS),
                       "group_scenarios": list(GROUP_SCENARIOS), "group_fraction": 0.06}})
    for mode in ("normal", "noisy"):
        save_results(process_run(run, mode=mode), run / mode / "results.json")
    return run


def run_scope(results: Mapping[str, Any]) -> Scope:
    """Serving-shaped rows of one processed run."""
    from streaming.quality.rules_v2 import select_current_v2

    run_id, rule = results["run_id"], results["rule_version"]
    generation = f"demo-{results['mode']}"
    data = Scope(generation_id=generation, cutoff_id=f"{generation}-cutoff", rule_version=rule,
                 run={"mode": results["mode"], "comparison_id": results["comparison_id"],
                      "snapshot_id": None, "rule_version": rule})
    for number, station in enumerate(EXPERIMENT_STATIONS):
        data.stations.append({
            "station_id": station, "name": f"Experiment station {number + 1} (synthetic)",
            "country_code": "VN", "locality": None, "timezone": "Asia/Ho_Chi_Minh",
            "latitude": 21.0, "longitude": 105.8 + number,
            "weather_location_id": f"demo-grid:{number + 1}"})
    data.records = [
        sanitize_decision(d["decision"], record_id=hashlib.sha256(
            f"{run_id}|{index}".encode()).hexdigest()[:24])
        for index, d in enumerate(results["decisions"])]
    current = select_current_v2(d["decision"] for d in results["decisions"])
    warned = defaultdict(list)
    for entry in results["warnings"]["entries"]:
        if entry["status"] not in ("ok", "insufficient_history"):
            warned[entry["event_id"]].append(entry["status"])
    usable = 0
    for decision in current:
        identity = decision["identity"]
        if decision["domain"] == "pm25":
            hour = _time(identity["period_start"])
            usable += decision["usable"]
            value = decision["pm25"]["value_ug_m3"] if decision["usable"] else None
            data.pm25.setdefault(identity["station_id"], []).append(_row(
                identity["station_id"], hour, value, execution="batch", generation=generation,
                reason=None if value is not None else ", ".join(decision["quality_flags"]),
                coverage=1.0 if value is not None else 0.0, count=1, rule_version=rule,
                warnings=tuple(warned[identity["event_id"]])))
        else:
            variables = {
                name: {"value": v["canonical_value"], "unit": v["canonical_unit"],
                       "usable": v["usable"], "flags": v["quality_flags"]}
                for name, v in decision["weather"]["variables"].items()}
            data.weather.setdefault(identity["location_id"], []).append({
                "key": f"{identity['valid_time']}|{identity['model']}",
                "location_id": identity["location_id"], "model": identity["model"],
                "valid_time": _time(identity["valid_time"]),
                "available_at": _time(decision["timestamps"]["available_at"]),
                "variables": variables, "status": "ready", "execution": "batch",
                "generation_id": generation, "dependency_version": "1", "rule_version": rule})
    data.coverage["pm25"] = (usable / (EXPERIMENT_HOURS * len(EXPERIMENT_STATIONS)), None)
    return data


class DemoRepository(MemoryRepository):
    demo = True

    def __init__(self, now: datetime):
        from api.report_builder import build_report
        from streaming.quality.paired_run import load_results

        self._now, self.phase = now, 0
        with tempfile.TemporaryDirectory(prefix="air-quality-demo-") as directory:
            run = _paired_run(Path(directory))
            report = build_report(run, synthetic=True)
            results = [load_results(run / mode / "results.json", mode=mode)
                       for mode in ("normal", "noisy")]
        self.reports = MemoryReports([report])
        scopes: dict[str | None, Scope] = {r["run_id"]: run_scope(r) for r in results}
        super().__init__({None: live_scope(now, 0), **scopes})

    def readiness(self):
        return {"demo_data": {"ok": True, "reason": None}}

    def advance(self) -> None:
        self.phase = (self.phase + 1) % len(PHASES)
        self.scopes[None] = live_scope(self._now, self.phase)

    def demo_state(self) -> dict[str, Any]:
        title, detail = PHASES[self.phase]
        return {"phase": self.phase, "phases": len(PHASES), "title": title, "detail": detail}
