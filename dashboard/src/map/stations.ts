import type { Station } from "../types";

export interface LocatedStation {
  station: Station;
  latitude: number;
  longitude: number;
}

export interface StationPlace {
  key: string;
  latitude: number;
  longitude: number;
  stations: Station[];
}

export interface Pm25Level {
  key: "good" | "moderate" | "sensitive" | "unhealthy" | "very-unhealthy" | "hazardous" | "unknown";
  label: string;
  range: string;
}

export const PM25_LEVELS: readonly Pm25Level[] = [
  { key: "good", label: "Good", range: "0–12" },
  { key: "moderate", label: "Moderate", range: "12–35" },
  { key: "sensitive", label: "Sensitive", range: "35–55" },
  { key: "unhealthy", label: "Unhealthy", range: "55–150" },
  { key: "very-unhealthy", label: "Very unhealthy", range: "150–250" },
  { key: "hazardous", label: "Hazardous", range: ">250" },
  { key: "unknown", label: "No data", range: "No data" },
];

const CASCADE_PRIORITY: Record<string, number> = {
  openaq: 0,
  waqi: 1,
  "open-meteo-aq": 2,
};

export function stationSource(station: Station): string {
  return station.source?.trim() || station.station_id.split(":", 1)[0];
}

function hasReading(station: Station): boolean {
  return station.latest_pm25_ug_m3 != null && Number.isFinite(station.latest_pm25_ug_m3);
}

/** Collapse multi-source stations linked to the same city grid point to the best active source. */
export function dedupeStations(stations: Station[]): Station[] {
  const bestSourceByLocation = new Map<string, { source: string; hasValue: boolean; rank: number }>();
  for (const station of stations) {
    const loc = station.weather_location_id;
    const source = stationSource(station);
    if (!loc || !(source in CASCADE_PRIORITY)) continue;
    const hasValue = hasReading(station);
    const rank = CASCADE_PRIORITY[source];
    const current = bestSourceByLocation.get(loc);
    if (
      !current
      || (hasValue && !current.hasValue)
      || (hasValue === current.hasValue && rank < current.rank)
    ) {
      bestSourceByLocation.set(loc, { source, hasValue, rank });
    }
  }
  return stations.filter((station) => {
    const loc = station.weather_location_id;
    const source = stationSource(station);
    if (!loc || !(source in CASCADE_PRIORITY)) return true;
    return bestSourceByLocation.get(loc)?.source === source;
  });
}

export function pm25Level(value: number | null | undefined): Pm25Level {
  if (value == null || !Number.isFinite(value) || value < 0) return PM25_LEVELS[6];
  if (value <= 12) return PM25_LEVELS[0];
  if (value <= 35.4) return PM25_LEVELS[1];
  if (value <= 55.4) return PM25_LEVELS[2];
  if (value <= 150.4) return PM25_LEVELS[3];
  if (value <= 250.4) return PM25_LEVELS[4];
  return PM25_LEVELS[5];
}

export function placePm25(place: StationPlace): number | null {
  let highest: number | null = null;
  for (const station of place.stations) {
    const value = station.latest_pm25_ug_m3;
    if (value != null && Number.isFinite(value) && (highest === null || value > highest)) {
      highest = value;
    }
  }
  return highest;
}

export function locateStation(station: Station): LocatedStation | null {
  const { latitude, longitude } = station;
  if (
    latitude === null
    || longitude === null
    || !Number.isFinite(latitude)
    || !Number.isFinite(longitude)
    || latitude < -90
    || latitude > 90
    || longitude < -180
    || longitude > 180
  ) {
    return null;
  }

  return {
    station,
    latitude,
    longitude,
  };
}

export function locateStations(stations: Station[]): LocatedStation[] {
  const located: LocatedStation[] = [];
  for (const station of stations) {
    const place = locateStation(station);
    if (place) located.push(place);
  }
  return located;
}

export function stationName(station: Station): string {
  return station.name?.trim() || station.station_id;
}

/** At an identical position, one map pin can open a list of all its stations. */
export function groupLocations(locations: LocatedStation[]): StationPlace[] {
  const places = new Map<string, StationPlace>();

  for (const { station, latitude, longitude } of locations) {
    const west = longitude === 180 ? -180 : longitude;
    const key = `${latitude},${west}`;
    const existing = places.get(key);
    if (existing) {
      existing.stations.push(station);
    } else {
      places.set(key, {
        key,
        latitude,
        longitude: west,
        stations: [station],
      });
    }
  }

  return [...places.values()];
}
