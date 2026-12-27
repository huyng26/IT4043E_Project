// Mirrors api/schemas.py (API schema version 1).
export type Status = "ready" | "empty" | "stale" | "recomputing" | "unavailable" | "failed";
export type Execution = "batch" | "speed" | "scan";

export interface Meta {
  demo: boolean;
  scope: "live" | "experiment" | null;
  run: { run_id: string; mode: string | null; comparison_id: string | null } | null;
  generated_at: string;
  status: Status;
  reason: string | null;
  rule_version: string | null;
  source_age_seconds: number | null;
  source_age_reason: string | null;
  processing_lag_seconds: number | null;
  processing_lag_reason: string | null;
  execution: Execution[];
  generation_id: string | null;
  cutoff_id: string | null;
}

export interface Reply<T> {
  meta: Meta;
  data: T;
  page?: { limit: number; next_cursor: string | null };
}

export interface Station {
  station_id: string;
  source?: string | null;
  name: string | null;
  country_code: string | null;
  locality: string | null;
  timezone: string | null;
  latitude: number | null;
  longitude: number | null;
  weather_location_id: string | null;
  latest_pm25_ug_m3?: number | null;
  latest_pm25_at?: string | null;
}

export interface Pm25Row {
  key: string;
  hour_start: string;
  value_ug_m3: number | null;
  usable: boolean;
  status: Status;
  reason: string | null;
  coverage: number | null;
  coverage_reason: string | null;
  observation_count: number;
  warnings: unknown[];
  execution: Execution | null;
  rule_version: string | null;
  /** Only in a combined city series: the source and station that supplied the hour. */
  source?: string;
  source_station_id?: string;
}

export interface CityHistory {
  location_id: string;
  members: string[];
  source_hours: Record<string, number>;
  rows: Pm25Row[];
}

export interface Latest {
  latest_observation: Pm25Row | null;
  latest_usable: Pm25Row | null;
}

export interface WeatherRow {
  key: string;
  model: string;
  valid_time: string;
  available_at: string | null;
  variables: Record<string, { value: number | null; unit: string | null; usable: boolean; flags: string[] }>;
}

export type Counts = Record<string, number>;

export interface DomainSummary {
  deliveries: number;
  accepted: number;
  quarantined: number;
  usable: number;
  repairs: Counts;
  flags: Counts;
  quarantine_reasons: Counts;
  coverage: number | null;
  coverage_reason: string | null;
}

export interface QualityRecord {
  record_id: string;
  domain: string;
  kinds: string[];
  disposition: string;
  reason: string | null;
  detail: string | null;
  station_id: string | null;
  location_id: string | null;
  event_time: string | null;
  usable: boolean;
  flags: string[];
  repairs: string[];
  fields: {
    name: string;
    received_value: string | number | boolean | null;
    received_unit: string | null;
    canonical_value: number | null;
    canonical_unit: string | null;
    usable: boolean;
  }[];
}

export interface ComparisonSummary {
  comparison_id: string;
  rule_version: string | null;
  profile: string | null;
  synthetic: boolean | null;
  runs: Record<"normal" | "noisy", { run_id: string; deliveries: number }> | null;
}

export type PointState = "unchanged" | "repaired" | "unusable" | "corrected" | "quarantined" | "omitted";

export interface SeriesPoint {
  time: string;
  normal: number | null;
  noisy_raw: number | null;
  noisy_raw_text: string | number | null;
  noisy_raw_unit: string | null;
  noisy: number | null;
  state: PointState;
  flags: string[];
  repairs: string[];
}

export interface Series {
  domain: "pm25" | "weather";
  entity_id: string;
  source_id: string;
  variable: string;
  unit: string | null;
  points: SeriesPoint[];
}

export interface Rate {
  value: number | null;
  numerator: number;
  denominator: number;
  reason: string | null;
}

export interface Evaluation {
  evaluation_version: string;
  checks: Record<string, boolean | null> | null;
  faults: { fault: string; domain: string; faulted: number; matched: number; match_rate: Rate }[] | null;
  repair_accuracy: Rate | null;
  control_false_positives: Record<string, { deliveries: number; false_positives: number; rate: Rate }> | null;
  corrections: { injected: number; not_revived: number } | null;
  coverage: Record<string, { normal_usable: number; noisy_usable: number; retained: Rate }> | null;
  aggregate_error: Record<
    string,
    { reference_keys: number; matched_keys: number; mean_absolute_error: number | null; reason: string | null }
  > | null;
}

export interface Comparison extends ComparisonSummary {
  snapshot_id: string | null;
  seed: number | null;
  injector_version: string | null;
  corruption: {
    input_records: number;
    selected_fraction: number;
    selected_records: number;
    effective_fraction: number | null;
  } | null;
  natural_defects: Record<string, { records: number; quarantined: number; flagged: number }> | null;
  evaluation: Evaluation;
  series: Series[];
  series_reason: string | null;
  examples: {
    fault: string;
    domain: string;
    variable: string;
    entity_id: string | null;
    time: string | null;
    reference_value: number | null;
    received_value: string | number | boolean | null;
    received_unit: string | null;
    received_readable: boolean;
    processed_value: number | null;
    disposition: string;
    reason: string | null;
    flags: string[];
    repairs: string[];
  }[];
}

export interface Forecast {
  station_id: string;
  origin: string;
  horizon_hours: number;
  valid_time: string;
  prediction_ug_m3: number | null;
  model_id: string;
  input_cutoff: string | null;
  status: Status;
}

export interface ForecastHorizonMetrics {
  horizon_hours: number;
  common_n: number;
  model_common_mae: number | null;
  model_common_rmse: number | null;
  persistence_n: number;
  persistence_mae: number | null;
  persistence_rmse: number | null;
}

export interface ForecastModelMetrics {
  model_id: string;
  split: string | null;
  horizons: ForecastHorizonMetrics[];
}
