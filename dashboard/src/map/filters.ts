import type { Station } from "../types";
import { stationName, type LocatedStation } from "./stations";

interface MapFilters {
  query: string;
  country: string;
}

const regionNames = new Intl.DisplayNames(["en"], { type: "region" });

export function countryOf(station: Station): string {
  const code = station.country_code?.trim().toUpperCase();
  return code && /^[A-Z]{2}$/.test(code) ? code : "";
}

export function mapCountries(locations: LocatedStation[]): [string, string][] {
  const codes = new Set(locations.map(({ station }) => countryOf(station)).filter(Boolean));
  return [...codes]
    .map((code): [string, string] => [code, regionNames.of(code) ?? code])
    .sort((a, b) => a[1].localeCompare(b[1]));
}

function fold(text: string): string {
  return text
    .normalize("NFD")
    .replace(/\p{Diacritic}/gu, "")
    .toLocaleLowerCase("en")
    .replaceAll("đ", "d");
}

export function filterLocations(locations: LocatedStation[], { query, country }: MapFilters): LocatedStation[] {
  const words = fold(query.trim()).split(/\s+/).filter(Boolean);
  return locations.filter(({ station }) => {
    const code = countryOf(station);
    if (country && code !== country) return false;
    if (!words.length) return true;

    const searchable = fold([
      stationName(station),
      station.station_id,
      station.locality ?? "",
      code,
      code ? regionNames.of(code) ?? "" : "",
    ].join(" "));
    return words.every((word) => searchable.includes(word));
  });
}
