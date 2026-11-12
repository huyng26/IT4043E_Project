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
