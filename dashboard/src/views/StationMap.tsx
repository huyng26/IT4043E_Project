import "leaflet/dist/leaflet.css";
import { useEffect, useMemo } from "react";
import type { Station } from "../types";
import { Card } from "../ui";
import { useLandLayer } from "../map/land";
import { useStationMarkers } from "../map/markers";
import { groupLocations, locateStations, stationName } from "../map/stations";
import { fitPlaces, useMapViewport } from "../map/viewport";
import "./station-map.css";

interface StationMapProps {
  stations: Station[];
  selected: Station;
  onChoose: (stationId: string) => void;
}

export function StationMap({ stations, selected, onChoose }: StationMapProps) {
  const locations = useMemo(() => locateStations(stations), [stations]);
  const places = useMemo(() => groupLocations(locations), [locations]);
  const { container, map } = useMapViewport();
  const outline = useLandLayer(map);

  useStationMarkers(map, places, selected.station_id, onChoose);
  useEffect(() => {
    if (map) fitPlaces(map, places);
  }, [map, places]);

  return (
    <Card
      title="Station map"
      note="Choose a marker to open that station’s PM2.5 and weather readings."
      className="station-map"
    >
      <div className="station-map-frame">
        <div
          ref={container}
          className="station-map-canvas"
          role="region"
          aria-label="Interactive station map"
          tabIndex={0}
        />
        <div className="station-map-controls" role="group" aria-label="Map zoom">
          <button type="button" aria-label="Zoom in" disabled={!map} onClick={() => map?.zoomIn()}>+</button>
          <button type="button" aria-label="Zoom out" disabled={!map} onClick={() => map?.zoomOut()}>−</button>
          <button type="button" disabled={!map} onClick={() => map && fitPlaces(map, places)}>Fit stations</button>
        </div>
      </div>
      <div className="station-map-footer">
        <span>{locations.length} of {stations.length} stations mapped</span>
        <span>Selected: <strong>{stationName(selected)}</strong></span>
        <span>Made with Natural Earth</span>
      </div>
      {outline === "unavailable" && (
        <p className="muted">The land outline is unavailable. Station positions can still be selected.</p>
      )}
    </Card>
  );
}
