import "leaflet/dist/leaflet.css";
import { useEffect, useMemo, useState } from "react";
import type { Station } from "../types";
import { Card, Select } from "../ui";
import { filterLocations, mapCountries } from "../map/filters";
import { useLandLayer } from "../map/land";
import { useStationMarkers } from "../map/markers";
import { groupLocations, locateStation, locateStations, stationName } from "../map/stations";
import { fitPlaces, useMapViewport } from "../map/viewport";
import "./station-map.css";

interface StationMapProps {
  stations: Station[];
  catalogHasMore: boolean;
  selected: Station;
  onChoose: (stationId: string) => void;
}

export function StationMap({ stations, catalogHasMore, selected, onChoose }: StationMapProps) {
  const [query, setQuery] = useState("");
  const [country, setCountry] = useState("");
  const locations = useMemo(() => locateStations(stations), [stations]);
  const countries = useMemo(() => mapCountries(locations), [locations]);
  const visible = useMemo(() => filterLocations(locations, { query, country }), [locations, query, country]);
  const places = useMemo(() => groupLocations(visible), [visible]);
  const { container, map } = useMapViewport();
  const outline = useLandLayer(map);
  const selectedLocation = locateStation(selected);
  const selectedVisible = visible.some(({ station }) => station.station_id === selected.station_id);
  const unmapped = stations.length - locations.length;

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
      <div className="station-map-filters">
        <label className="field">
          <span>Search the map</span>
          <input
            type="search"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            placeholder="Station, city, or ID"
          />
        </label>
        <Select
          name="Map country"
          value={country}
          onChange={setCountry}
          options={[["", "All countries"], ...countries]}
        />
        {(query || country) && (
          <button
            type="button"
            onClick={() => {
              setQuery("");
              setCountry("");
            }}
          >
            Clear map filters
          </button>
        )}
      </div>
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
        <span>{visible.length} visible · {locations.length} of {stations.length} stations mapped</span>
        <span>Selected: <strong>{stationName(selected)}</strong></span>
        <span>Made with Natural Earth</span>
      </div>
      <div className="station-map-notes" role="status">
        {locations.length === 0 && <p>The catalog has no stations with geographic coordinates.</p>}
        {locations.length > 0 && visible.length === 0 && <p>No mapped stations match these filters.</p>}
        {!selectedLocation && <p>The selected station has no map position. Its readings remain available below.</p>}
        {selectedLocation && !selectedVisible && <p>The selected station is outside the current map filters.</p>}
        {unmapped > 0 && <p>{unmapped} {unmapped === 1 ? "station has" : "stations have"} no usable coordinates.</p>}
        {catalogHasMore && <p>The map shows stations on the loaded catalog page.</p>}
      </div>
      {outline === "unavailable" && (
        <p className="muted">The land outline is unavailable. Station positions can still be selected.</p>
      )}
    </Card>
  );
}
