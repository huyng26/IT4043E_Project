"""Versioned response models. Fields not listed here never leave the API."""

from datetime import timezone
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, AwareDatetime, BaseModel, Field

API_SCHEMA_VERSION = 1

Utc = Annotated[AwareDatetime, AfterValidator(lambda value: value.astimezone(timezone.utc))]
Scope = Literal["live", "experiment"]
Domain = Literal["pm25", "weather"]
Status = Literal["ready", "empty", "stale", "recomputing", "unavailable", "failed"]
# scan: an hourly value kept from the global latest-value scan, without quality rules.
Execution = Literal["batch", "speed", "scan"]


class RunInfo(BaseModel):
    run_id: str
    mode: str | None = None
    comparison_id: str | None = None
    snapshot_id: str | None = None
    metadata_reason: str | None = None


class Meta(BaseModel):
    schema_version: int = API_SCHEMA_VERSION
    demo: bool
    scope: Scope | None = None
    run: RunInfo | None = None
    generated_at: Utc
    status: Status
    reason: str | None = None
    rule_version: str | None = None
    event_time_start: Utc | None = None
    event_time_end: Utc | None = None
    source_age_seconds: float | None = None
    source_age_reason: str | None = None
    processing_lag_seconds: float | None = None
    processing_lag_reason: str | None = None
    execution: list[Execution] = []
    generation_id: str | None = None
    cutoff_id: str | None = None


class Page(BaseModel):
    limit: int
    next_cursor: str | None = None


class Station(BaseModel):
    station_id: str
    source: str | None = Field(None, description="openaq, waqi (AQI-derived) or open-meteo-aq (modeled)")
    name: str | None = None
    country_code: str | None = None
    locality: str | None = Field(None, description="Source label, not a verified boundary")
    timezone: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    weather_location_id: str | None = None
    latest_pm25_ug_m3: float | None = Field(None, description="Latest usable PM2.5 reading (µg/m³)")
    latest_pm25_at: Utc | None = None


class Pm25Row(BaseModel):
    key: str
    station_id: str
    hour_start: Utc
    value_ug_m3: float | None
    usable: bool
    status: Status
    reason: str | None = None
    coverage: float | None = Field(None, description="null means unknown; 0 means measured zero")
    coverage_reason: str | None = None
    observation_count: int = 0
    warnings: list[Any] = []
    execution: Execution | None = None
    generation_id: str | None = None
    dependency_version: Any = None
    rule_version: str | None = None


class WeatherValue(BaseModel):
    value: float | None
    unit: str | None = None
    usable: bool
    flags: list[str] = []


class WeatherRow(BaseModel):
    key: str
    location_id: str
    model: str
    valid_time: Utc
    available_at: Utc | None = None
    lead_time_seconds: float | None = Field(None, description="valid_time minus available_at")
    variables: dict[str, WeatherValue]
    status: Status
    execution: Execution | None = None
    generation_id: str | None = None
    dependency_version: Any = None
    rule_version: str | None = None


class Latest(BaseModel):
    latest_observation: Pm25Row | None
    latest_usable: Pm25Row | None


class DomainSummary(BaseModel):
    deliveries: int
    accepted: int
    quarantined: int
    usable: int
    repairs: dict[str, int] = {}
    flags: dict[str, int] = {}
    quarantine_reasons: dict[str, int] = {}
    coverage: float | None = None
    coverage_reason: str | None = None


class QualitySummary(BaseModel):
    domains: dict[str, DomainSummary]


class RecordField(BaseModel):
    name: str
    received_value: Any = None
    received_unit: Any = None
    canonical_value: float | None = None
    canonical_unit: str | None = None
    usable: bool
    flags: list[str] = []
    repairs: list[str] = []


class QualityRecord(BaseModel):
    record_id: str
    domain: str
    kinds: list[Literal["repair", "quarantine", "flag"]]
    disposition: Literal["accepted", "quarantined"]
    reason: str | None = None
    detail: str | None = None
    rule_version: str | None = None
    station_id: str | None = None
    location_id: str | None = None
    event_time: Utc | None = None
    usable: bool
    flags: list[str] = []
    repairs: list[str] = []
    fields: list[RecordField] = []
    payload_sha256: str | None = None


class RunRef(BaseModel):
    run_id: str
    deliveries: int


class ComparisonSummary(BaseModel):
    comparison_id: str
    rule_version: str | None = None
    profile: str | None = None
    synthetic: bool | None = None
    runs: dict[str, RunRef] | None = None


class SeriesPoint(BaseModel):
    time: Utc
    normal: float | None
    noisy_raw: float | None
    noisy_raw_text: Any = None
    noisy_raw_unit: Any = None
    noisy: float | None
    state: Literal["unchanged", "repaired", "unusable", "corrected", "quarantined", "omitted"]
    flags: list[str] = []
    repairs: list[str] = []


class Series(BaseModel):
    domain: Domain
    entity_id: str
    source_id: str
    variable: str
    unit: str | None = None
    points: list[SeriesPoint]


class Example(BaseModel):
    fault: str
    domain: Domain
    variable: str
    entity_id: str | None = None
    time: Utc | None = None
    reference_value: float | None = None
    received_value: Any = None
    received_unit: Any = None
    received_readable: bool = True
    processed_value: float | None = None
    disposition: str
    reason: str | None = None
    flags: list[str] = []
    repairs: list[str] = []


class Comparison(ComparisonSummary):
    snapshot_id: str | None = None
    seed: int | None = None
    injector_version: str | None = None
    corruption: dict[str, float | None] | None = None
    natural_defects: dict[str, dict[str, int]] | None = None
    evaluation: dict[str, Any]
    series: list[Series] = []
    series_reason: str | None = None
    examples: list[Example] = []


class Forecast(BaseModel):
    station_id: str
    origin: Utc
    horizon_hours: int
    valid_time: Utc
    prediction_ug_m3: float | None
    model_id: str
    input_cutoff: Utc | None = None
    status: Status


class ModelMetrics(BaseModel):
    model_id: str
    split: str | None = None
    horizons: list[dict[str, Any]] = []


class StationsResponse(BaseModel):
    meta: Meta
    data: list[Station]
    page: Page


class HistoryResponse(BaseModel):
    meta: Meta
    data: list[Pm25Row]
    page: Page


class CityPm25Row(Pm25Row):
    source: str = Field(description="the cascade tier that supplied this hour")
    source_station_id: str


class CityHistory(BaseModel):
    location_id: str
    members: list[str]
    source_hours: dict[str, int] = Field(description="usable hours supplied by each source")
    rows: list[CityPm25Row]


class CityHistoryResponse(BaseModel):
    meta: Meta
    data: CityHistory


class LatestResponse(BaseModel):
    meta: Meta
    data: Latest


class WeatherResponse(BaseModel):
    meta: Meta
    data: list[WeatherRow]
    page: Page


class QualitySummaryResponse(BaseModel):
    meta: Meta
    data: QualitySummary


class QualityRecordsResponse(BaseModel):
    meta: Meta
    data: list[QualityRecord]
    page: Page


class ComparisonsResponse(BaseModel):
    meta: Meta
    data: list[ComparisonSummary]


class ComparisonResponse(BaseModel):
    meta: Meta
    data: Comparison


class ForecastsResponse(BaseModel):
    meta: Meta
    data: list[Forecast]


class ForecastStationsResponse(BaseModel):
    meta: Meta
    data: list[str]


class ModelMetricsResponse(BaseModel):
    meta: Meta
    data: ModelMetrics | None


class ErrorBody(BaseModel):
    code: str
    message: str
    details: list[dict[str, str]] = []


class ErrorResponse(BaseModel):
    error: ErrorBody
