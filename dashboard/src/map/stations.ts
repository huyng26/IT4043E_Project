import type { Station } from "../types";

export interface LocatedStation {
  station: Station;
  latitude: number;
  longitude: number;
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
