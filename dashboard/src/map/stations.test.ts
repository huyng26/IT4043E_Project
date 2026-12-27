import { describe, expect, it } from "vitest";
import type { Station } from "../types";
import { filterLocations, mapCountries } from "./filters";
import {
  dedupeStations, groupLocations, isRecent, locateStation, locateStations, placePm25, pm25Level, stationName,
} from "./stations";

function station(id: string, fields: Partial<Station> = {}): Station {
  return {
    station_id: id,
    name: id,
    country_code: null,
    locality: null,
    timezone: null,
    weather_location_id: null,
    latitude: 21,
    longitude: 105,
    ...fields,
  };
}

describe("station locations", () => {
  it("keeps real zero coordinates and rejects unknown or invalid locations", () => {
    const equator = station("zero", { latitude: 0, longitude: 0 });
    const catalog = [
      equator,
      station("boundary", { latitude: 90, longitude: -180 }),
      station("missing", { longitude: null }),
      station("invalid latitude", { latitude: 90.5 }),
      station("invalid longitude", { longitude: -181 }),
      station("infinite", { latitude: Infinity }),
      station("NaN", { longitude: NaN }),
    ];

    expect(locateStation(equator)).toEqual({ station: equator, latitude: 0, longitude: 0 });
    expect(locateStations(catalog).map(({ station: item }) => item.station_id)).toEqual(["zero", "boundary"]);
    expect(stationName(station("named-by-id", { name: "  " }))).toBe("named-by-id");
  });

  it("groups exact matches and treats both dateline representations as the same place", () => {
    const catalog = [
      station("west", { longitude: -180 }),
      station("east", { longitude: 180 }),
      station("nearby", { longitude: 179.999 }),
    ];

    const places = groupLocations(locateStations(catalog));
    expect(places).toHaveLength(2);
    expect(places[0].longitude).toBe(-180);
    expect(places[0].stations.map((item) => item.station_id)).toEqual(["west", "east"]);
    expect(places[1].stations[0].station_id).toBe("nearby");
  });
});

describe("station map filtering", () => {
  const locations = locateStations([
    station("source:42", { name: "Trạm Hải Châu", locality: "Đà Nẵng", country_code: "vn" }),
    station("source:43", { name: "Tokyo Central", locality: "Tokyo", country_code: "JP" }),
    station("source:44", { name: "Tokyo backup", locality: "Tokyo", country_code: null }),
  ]);
  const matches = (query: string, country = "") =>
    filterLocations(locations, { query, country }).map(({ station: item }) => item.station_id);

  it("searches without requiring accents and combines terms across catalog fields", () => {
    expect(matches("da nang HAi")).toEqual(["source:42"]);
    expect(matches("source:43")).toEqual(["source:43"]);
    expect(matches("vietnam")).toEqual(["source:42"]);
    expect(matches("hanoi")).toEqual([]);
  });

  it("shows valid catalog regions and applies the region filter jointly with search", () => {
    expect(mapCountries(locations)).toEqual([["JP", "Japan"], ["VN", "Vietnam"]]);
    expect(matches("tokyo", "JP")).toEqual(["source:43"]);
    expect(matches("tokyo")).toEqual(["source:43", "source:44"]);
    expect(matches("tokyo", "VN")).toEqual([]);
  });
});

describe("multi-source deduplication and PM2.5 severity levels", () => {
  it("collapses cascade stations sharing one weather grid point to one winner", () => {
    const catalog = [
      station("open-meteo-aq:city1", { weather_location_id: "open-meteo:city1", latest_pm25_ug_m3: 14 }),
      station("waqi:100", { weather_location_id: "open-meteo:city1", latest_pm25_ug_m3: 18 }),
      station("openaq:1", { weather_location_id: "open-meteo:city1", latest_pm25_ug_m3: 16 }),
      station("open-meteo-aq:city2", { weather_location_id: "open-meteo:city2", latest_pm25_ug_m3: 22 }),
      station("openaq:2", { weather_location_id: "open-meteo:city2", latest_pm25_ug_m3: null }),
      station("openaq:unlinked", { weather_location_id: null }),
      station("demo:1", { weather_location_id: "demo-grid:1" }),
      station("demo:2", { weather_location_id: "demo-grid:1" }),
    ];

    expect(dedupeStations(catalog).map((item) => item.station_id)).toEqual([
      "openaq:1",
      "open-meteo-aq:city2",
      "openaq:unlinked",
      "demo:1",
      "demo:2",
    ]);
  });

  const now = Date.parse("2026-12-25T18:00:00Z");
  const fresh = { latest_pm25_at: "2026-12-24T18:00:00Z" };
  const old = { latest_pm25_at: "2026-12-24T17:59:59Z" };

  it("treats readings older than 24 hours, or without a time, as not recent", () => {
    expect(isRecent(station("a", { latest_pm25_ug_m3: 5, ...fresh }), now)).toBe(true);
    expect(isRecent(station("b", { latest_pm25_ug_m3: 5, ...old }), now)).toBe(false);
    expect(isRecent(station("c", { latest_pm25_ug_m3: 5 }), now)).toBe(false);
    expect(isRecent(station("d", fresh), now)).toBe(false);

    const [place] = groupLocations(locateStations([
      station("old", { latest_pm25_ug_m3: 90, ...old }), station("new", { latest_pm25_ug_m3: 7, ...fresh }),
    ]));
    expect(placePm25(place, now)).toBe(7);
    expect(placePm25({ ...place, stations: [place.stations[0]] }, now)).toBeNull();
  });

  it("prefers a recent lower-priority source over an old higher-priority one", () => {
    const point = { weather_location_id: "open-meteo:city1", latest_pm25_ug_m3: 5 };
    const catalog = [station("openaq:1", { ...point, ...old }), station("waqi:1", { ...point, ...fresh })];
    expect(dedupeStations(catalog, now).map((item) => item.station_id)).toEqual(["waqi:1"]);
  });

  it("maps PM2.5 concentrations to severity classes", () => {
    expect(pm25Level(null).key).toBe("unknown");
    expect(pm25Level(8.5).key).toBe("good");
    expect(pm25Level(25).key).toBe("moderate");
    expect(pm25Level(42).key).toBe("sensitive");
    expect(pm25Level(80).key).toBe("unhealthy");
    expect(pm25Level(180).key).toBe("very-unhealthy");
    expect(pm25Level(300).key).toBe("hazardous");
  });
});
