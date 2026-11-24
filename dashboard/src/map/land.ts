import type { MultiPolygon } from "geojson";
import { geoJSON, type GeoJSON, type Map as LeafletMap } from "leaflet";
import { useEffect, useState } from "react";
import { getJson } from "../api";

type LandStatus = "loading" | "ready" | "unavailable";

const LAND_PATH = `${import.meta.env.BASE_URL}maps/world-land.json`;

export function useLandLayer(map: LeafletMap | null): LandStatus {
  const [status, setStatus] = useState<LandStatus>("loading");

  useEffect(() => {
    if (!map) return;

    const controller = new AbortController();
    let layer: GeoJSON | null = null;
    setStatus("loading");

    async function loadOutline(viewport: LeafletMap) {
      try {
        const land = await getJson<MultiPolygon>(LAND_PATH, controller.signal);
        if (controller.signal.aborted) return;
        if (land.type !== "MultiPolygon" || !Array.isArray(land.coordinates)) {
          throw new Error("invalid land geometry");
        }

        layer = geoJSON(land, {
          interactive: false,
          style: {
            color: "var(--map-coast)",
            fillColor: "var(--map-land)",
            weight: 1,
            opacity: 1,
            fillOpacity: 1,
          },
        }).addTo(viewport);
        setStatus("ready");
      } catch {
        if (!controller.signal.aborted) setStatus("unavailable");
      }
    }

    void loadOutline(map);
    return () => {
      controller.abort();
      layer?.remove();
    };
  }, [map]);

  return status;
}
