import "leaflet/dist/leaflet.css";
import { useMemo, useRef, useState } from "react";
import type { Load } from "../api";
import { HOUR, number, useTime } from "../format";
import type { Latest, Reply, Station } from "../types";
import { Card, Select } from "../ui";
import { filterLocations, mapCountries } from "../map/filters";
import { useLandLayer } from "../map/land";
import { useStationMarkers } from "../map/markers";
import { groupLocations, locateStation, locateStations, PM25_LEVELS, STALE_AFTER_MS, stationName } from "../map/stations";
import { fitPlaces, useMapViewport, useStationCamera } from "../map/viewport";
import "./station-map.css";

interface StationMapProps {
  stations: Station[];
  selected: Station;
  latest: Load<Reply<Latest>>;
  nation?: string;
  onChoose: (stationId: string) => void;
}

export function StationMap({ stations, selected, latest, nation = "", onChoose }: StationMapProps) {
  const searchInput = useRef<HTMLInputElement>(null);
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
  const focusCountry = country || nation;

  useStationMarkers(map, places, selected.station_id, onChoose);
  useStationCamera(map, places, selected.station_id, focusCountry);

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
            ref={searchInput}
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
              searchInput.current?.focus();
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
      <div className="station-map-legend" aria-label="PM2.5 color scale">
        <span>PM2.5 (µg/m³):</span>
        {PM25_LEVELS.map((level) => (
          <span key={level.key} className="station-map-legend-item">
            <span className={`station-map-swatch pm25-${level.key}`} aria-hidden="true" />
            {level.label}{level.range !== level.label ? ` (${level.range})` : ""}
          </span>
        ))}
      </div>
      <div className="station-map-footer">
        <span>{visible.length} visible · {locations.length} of {stations.length} stations mapped</span>
        <span>Made with Natural Earth</span>
      </div>
      <SelectedStation station={selected} latest={latest} />
      <div className="station-map-notes" role="status">
        {locations.length === 0 && <p>The catalog has no stations with geographic coordinates.</p>}
        {locations.length > 0 && visible.length === 0 && <p>No mapped stations match these filters.</p>}
        {!selectedLocation && <p>The selected station has no map position. Its readings remain available below.</p>}
        {selectedLocation && !selectedVisible && <p>The selected station is outside the current map filters.</p>}
        {unmapped > 0 && <p>{unmapped} {unmapped === 1 ? "station has" : "stations have"} no usable coordinates.</p>}
      </div>
      {outline === "unavailable" && (
        <p className="muted">The land outline is unavailable. Station positions can still be selected.</p>
      )}
    </Card>
  );
}

function SelectedStation({ station, latest }: { station: Station; latest: Load<Reply<Latest>> }) {
  const format = useTime();
  const location = locateStation(station);
  const reading = latest.data?.data.latest_usable;
  // The hourly history stops for stations that only the global scan follows; the catalog
  // reading (hour end) is then the newer one, and the one the marker shows.
  const measured = reading?.value_ug_m3 != null
    ? { value: reading.value_ug_m3, end: Date.parse(reading.hour_start) + HOUR } : null;
  const scanned = station.latest_pm25_ug_m3 != null && station.latest_pm25_at
    ? { value: station.latest_pm25_ug_m3, end: Date.parse(station.latest_pm25_at) } : null;
  const newest = scanned && (!measured || scanned.end > measured.end) ? scanned : measured;
  const old = newest !== null && Date.now() - newest.end > STALE_AFTER_MS;
  const locality = [station.locality, station.country_code].filter(Boolean).join(", ");

  return (
    <div className="station-map-selection" aria-label="Selected station" role="group">
      <div>
        <p className="station-map-label">Selected station</p>
        <p className="station-map-value">{stationName(station)}</p>
        {locality && <p className="muted">{locality}</p>}
        <p className="muted">
          {location
            ? `${location.latitude.toFixed(4)}°, ${location.longitude.toFixed(4)}°`
            : "Coordinates unavailable"}
        </p>
      </div>
      <div aria-live="polite">
        <p className="station-map-label">Latest usable PM2.5</p>
        {latest.loading && !latest.data && !newest ? (
          <p className="muted">Loading the reading…</p>
        ) : latest.error && !newest ? (
          <p className="muted">Latest reading unavailable</p>
        ) : newest ? (
          <>
            <p className={old ? "station-map-value muted" : "station-map-value"}>{number(newest.value, 2)} <small>µg/m³</small></p>
            <p className="muted">Hour ending {format(new Date(newest.end).toISOString())}</p>
            {old && <p className="muted">No recent data: this reading is more than 24 hours old.</p>}
          </>
        ) : (
          <p className="muted">No usable reading</p>
        )}
      </div>
    </div>
  );
}
