import { CRS, latLngBounds, map as leafletMap, type Map as LeafletMap } from "leaflet";
import { useEffect, useRef, useState } from "react";
import { countryOf } from "./filters";
import type { StationPlace } from "./stations";

const WORLD_BOUNDS = latLngBounds([[-90, -180], [90, 180]]);
const ZOOM_OPTIONS = { animate: false };

export function useMapViewport() {
  const container = useRef<HTMLDivElement>(null);
  const [map, setMap] = useState<LeafletMap | null>(null);

  useEffect(() => {
    const element = container.current;
    if (!element) return;

    const viewport = leafletMap(element, {
      crs: CRS.EPSG4326,
      minZoom: -2,
      maxZoom: 12,
      zoomControl: false,
      attributionControl: false,
      scrollWheelZoom: false,
      maxBounds: WORLD_BOUNDS.pad(0.1),
      maxBoundsViscosity: 0.8,
    });
    viewport.setView([14, 0], 0, ZOOM_OPTIONS);
    setMap(viewport);

    const observer = typeof ResizeObserver === "undefined" ? null
      : new ResizeObserver(() => viewport.invalidateSize({ animate: false, debounceMoveend: true }));
    observer?.observe(element);

    return () => {
      observer?.disconnect();
      viewport.remove();
    };
  }, []);

  return { container, map };
}

export function fitPlaces(map: LeafletMap, places: StationPlace[]) {
  const size = map.getSize();
  if (size.x < 80 || size.y < 80) return;

  const bounds = places.length
    ? latLngBounds(places.map(({ latitude, longitude }) => [latitude, longitude]))
    : WORLD_BOUNDS;
  map.fitBounds(bounds, {
    animate: false,
    padding: [32, 32],
    maxZoom: 6,
  });
}

export function useStationCamera(
  map: LeafletMap | null,
  places: StationPlace[],
  selectedId: string,
  focusCountry = "",
) {
  const previous = useRef<{ map: LeafletMap; geometry: string; selectedId: string; focusCountry: string } | null>(null);

  useEffect(() => {
    if (!map) return;

    const geometry = places.map(({ key }) => key).sort().join(";");
    const state = previous.current;
    if (state?.map !== map || state.geometry !== geometry || state.focusCountry !== focusCountry) {
      // Catalog refreshes usually return a new array with the same locations.
      // Fit only new geometry or country focus, so regular refreshes preserve manual navigation.
      const targets = focusCountry
        ? places.filter((place) => place.stations.some((station) => countryOf(station) === focusCountry))
        : places;
      fitPlaces(map, targets.length ? targets : places);
    } else if (state.selectedId !== selectedId) {
      const place = places.find(({ stations }) => stations.some((station) => station.station_id === selectedId));
      if (place) {
        const anchor: [number, number] = [place.latitude, place.longitude];
        if (!map.getBounds().contains(anchor)) map.panTo(anchor, ZOOM_OPTIONS);
      }
    }

    previous.current = { map, geometry, selectedId, focusCountry };
  }, [map, places, selectedId, focusCountry]);
}
