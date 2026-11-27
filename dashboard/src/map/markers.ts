import { divIcon, layerGroup, marker, type Map as LeafletMap, type Marker } from "leaflet";
import { useEffect, useRef } from "react";
import { stationName, type StationPlace } from "./stations";

type ChooseStation = (stationId: string) => void;

interface PlaceMarker {
  place: StationPlace;
  marker: Marker;
}

function createMarker(place: StationPlace, onChoose: ChooseStation): Marker {
  const station = place.stations[0];
  const title = stationName(station);
  const pin = marker([place.latitude, place.longitude], {
    title,
    alt: title,
    keyboard: true,
    icon: divIcon({
      className: "station-pin",
      iconSize: [26, 26],
      iconAnchor: [13, 13],
    }),
  });
  pin.on("add", () => pin.getElement()?.setAttribute("aria-label", title));
  pin.on("click", () => onChoose(station.station_id));
  return pin;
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
      icon?.setAttribute("aria-pressed", String(selected));
    }
  }, [map, places, activeStationId]);
}
