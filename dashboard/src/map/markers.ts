import { divIcon, layerGroup, marker, type Map as LeafletMap, type Marker } from "leaflet";
import { useEffect, useRef } from "react";
import { isRecent, placePm25, pm25Level, stationName, type StationPlace } from "./stations";
import type { Station } from "../types";

type ChooseStation = (stationId: string) => void;

interface PlaceMarker {
  place: StationPlace;
  marker: Marker;
}

function createMarker(place: StationPlace, onChoose: ChooseStation): Marker {
  const station = place.stations[0];
  const multiple = place.stations.length > 1;
  const title = multiple ? `${place.stations.length} stations at this location` : stationName(station);
  const size = multiple ? 20 : 11;
  const value = placePm25(place);
  const level = pm25Level(value);

  const badge = document.createElement("span");
  badge.setAttribute("aria-hidden", "true");
  if (multiple) badge.textContent = String(place.stations.length);

  const pin = marker([place.latitude, place.longitude], {
    title,
    alt: title,
    keyboard: true,
    icon: divIcon({
      html: badge,
      className: `${multiple ? "station-pin station-pin-group" : "station-pin"} pm25-${level.key}`,
      iconSize: [size, size],
      iconAnchor: [size / 2, size / 2],
    }),
  });
  const summary = value !== null
    ? `${multiple ? `${place.stations.length} stations · up to` : `${title} ·`} ${value.toFixed(1)} µg/m³ (${level.label})`
    : multiple
      ? title
      : `${title} · No recent PM2.5${lastReading(station)}`;
  pin.bindTooltip(summary, { direction: "top", offset: [0, -6] });
  let iconElement: HTMLElement | undefined;

  function activateWithKeyboard(event: KeyboardEvent) {
    if (event.repeat || (event.key !== "Enter" && event.key !== " ")) return;

    event.preventDefault();
    event.stopPropagation();
    if (multiple) {
      pin.togglePopup();
    } else {
      onChoose(station.station_id);
    }
  }

  pin.on("add", () => {
    iconElement = pin.getElement();
    iconElement?.setAttribute("aria-label", title);
    if (multiple) iconElement?.setAttribute("aria-haspopup", "true");
    // Leaflet's div marker is focusable but does not inherit native button activation.
    iconElement?.addEventListener("keydown", activateWithKeyboard);
  });
  pin.on("remove", () => {
    iconElement?.removeEventListener("keydown", activateWithKeyboard);
    iconElement = undefined;
  });
  if (multiple) {
    pin.bindPopup(stationChoices(place, (id) => {
      onChoose(id);
      pin.closePopup();
      pin.getElement()?.focus({ preventScroll: true });
    }), { maxHeight: 240, maxWidth: 260 });
    pin.on("popupopen", () => {
      pin.getPopup()?.getElement()?.querySelector("button")?.focus({ preventScroll: true });
    });
  } else {
    pin.on("click", () => onChoose(station.station_id));
  }

  return pin;
}

/** The old value and its day, for a station whose reading is too old to color. */
function lastReading(station: Station): string {
  const { latest_pm25_ug_m3: value, latest_pm25_at: at } = station;
  if (value == null || !Number.isFinite(value) || !at) return "";
  return ` (last ${value.toFixed(1)} µg/m³ on ${at.slice(0, 10)})`;
}

function stationChoices(place: StationPlace, onChoose: ChooseStation): HTMLElement {
  const list = document.createElement("ul");
  list.className = "station-map-choices";
  list.setAttribute("aria-label", "Stations at this location");
  for (const station of place.stations) {
    const item = document.createElement("li");
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = stationName(station);
    button.addEventListener("click", () => onChoose(station.station_id));
    item.append(button);
    const value = station.latest_pm25_ug_m3;
    if (value != null && Number.isFinite(value)) {
      const reading = document.createElement("span");
      reading.className = "station-choice-pm25";
      reading.textContent = isRecent(station)
        ? `${value.toFixed(1)} µg/m³`
        : `No recent PM2.5${lastReading(station)}`;
      item.append(reading);
    }
    list.append(item);
  }
  return list;
}

export function useStationMarkers(
  map: LeafletMap | null,
  places: StationPlace[],
  activeStationId: string,
  onChoose: ChooseStation,
) {
  const rendered = useRef<PlaceMarker[]>([]);

  useEffect(() => {
    if (!map) return;

    const layer = layerGroup().addTo(map);
    rendered.current = places.map((place) => ({
      place,
      marker: createMarker(place, onChoose).addTo(layer),
    }));
    return () => {
      rendered.current = [];
      layer.remove();
    };
  }, [map, places, onChoose]);

  useEffect(() => {
    for (const entry of rendered.current) {
      const selected = entry.place.stations.some((station) => station.station_id === activeStationId);
      entry.marker.setZIndexOffset(selected ? 1000 : 0);
      const icon = entry.marker.getElement();
      icon?.classList.toggle("is-selected", selected);
      if (entry.place.stations.length === 1) {
        icon?.setAttribute("aria-pressed", String(selected));
      }
    }
  }, [map, places, activeStationId]);
}
