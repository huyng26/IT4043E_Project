import { describe, expect, it } from "vitest";
import type { Station } from "../types";
import { filterLocations, mapCountries } from "./filters";
import { groupLocations, locateStation, locateStations, stationName } from "./stations";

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
