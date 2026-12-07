import { createContext, useContext } from "react";

export const HOUR = 3_600_000;
export type Zone = "UTC" | "local";
export const ZoneContext = createContext<Zone>("UTC");

const CODES: Record<string, string> = {
  pm25: "PM2.5",
  temperature_2m: "Temperature",
  relative_humidity_2m: "Relative humidity",
  surface_pressure: "Surface pressure",
  wind_speed_10m: "Wind speed",
  wind_direction_10m: "Wind direction",
  precipitation: "Precipitation",
  numeric_string_parsed: "Number sent as text",
  timestamp_normalized_to_utc: "Time zone normalized",
  unit_converted_to_ug_m3: "Unit converted to µg/m³",
  unit_converted_to_canonical: "Unit converted",
  unit_alias_normalized: "Unit spelling normalized",
  wind_direction_360_normalized: "Wind direction 360° to 0°",
  negative_concentration: "Negative concentration",
  missing_value: "Missing value",
  unsupported_unit: "Unsupported unit",
  out_of_physical_range: "Physically impossible",
  invalid_json: "Unreadable payload",
  integrity_mismatch: "Integrity check failed",
  stream_rejection: "Rejected by live validation",
  duplicate_delivery: "Duplicate delivery",
  delayed_delivery: "Delayed delivery",
  numeric_string: "Number sent as text",
  equivalent_timezone: "Equivalent time zone",
  supported_unit_variation: "Supported unit change",
  impossible_value: "Impossible value",
  malformed_payload: "Malformed payload",
  correction_to_null: "Correction to null",
  missing_interval: "Missing interval",
};

/** Plain words for a code; "variable:flag" becomes "Variable: flag". */
export function label(code: string): string {
  if (code.includes(":")) {
    const [variable, flag] = code.split(":");
    return `${label(variable)}: ${label(flag).toLowerCase()}`;
  }
  if (CODES[code]) return CODES[code];
  const text = code.replaceAll("_", " ");
  return text.charAt(0).toUpperCase() + text.slice(1);
}

export function number(value: number | null | undefined, digits = 1): string {
  if (value == null) return "–";
  return value.toLocaleString("en", { maximumFractionDigits: digits });
}

export function percent(value: number | null | undefined, digits = 0): string {
  return value == null ? "–" : `${number(value * 100, digits)}%`;
}

export function duration(seconds: number | null | undefined): string {
  if (seconds == null) return "Unknown";
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes} min`;
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return `${hours} h ${minutes % 60} min`;
  return `${Math.round(hours / 24)} days`;
}

export function time(value: string | number, zone: Zone, part: "full" | "day" | "hour" = "full"): string {
  const options: Intl.DateTimeFormatOptions = { hourCycle: "h23", timeZone: zone === "UTC" ? "UTC" : undefined };
  if (part !== "hour") Object.assign(options, { day: "numeric", month: "short" });
  if (part !== "day") Object.assign(options, { hour: "2-digit", minute: "2-digit" });
  const text = new Date(value).toLocaleString("en-GB", options);
  return part === "full" ? `${text}${zone === "UTC" ? " UTC" : ""}` : text;
}

export function useTime() {
  const zone = useContext(ZoneContext);
  return (value: string | number, part?: "full" | "day" | "hour") => time(value, zone, part);
}
