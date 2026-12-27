import type { Filters } from "../App";
import { url, useApi } from "../api";
import { Chart, Table, hours } from "../Chart";
import { HOUR, number, stationPlace, useTime } from "../format";
import { modeledStation } from "../map/stations";
import type { Forecast as Row, Reply, Station } from "../types";
import { Card, Loaded, Notice, StatusChip, Tile } from "../ui";
import { ForecastMetrics } from "./ForecastMetrics";

const FORECAST_HOURS = 24;

export function Forecast({ scope, runId, station, refresh }: Filters & { station: Station }) {
  const format = useTime();
  const target = (id: string) => url("/api/v1/forecasts", { scope, run_id: runId, station_id: id });
  const own = useApi<Reply<Row[]>>(target(station.station_id), refresh);
  // A sensor without its own forecast shows the one of its city point, labelled as such.
  const modeled = scope === "live" && own.data?.data.length === 0 ? modeledStation(station) : null;
  const fallback = useApi<Reply<Row[]>>(modeled && target(modeled), refresh);
  const useFallback = modeled !== null && (fallback.loading || Boolean(fallback.data?.data.length));
  const load = useFallback ? fallback : own;

  return (
    <Loaded load={load} what="forecasts">
      {({ data, meta }) => {
        const first = data[0];
        const place = stationPlace(station);
        return (
          <>
            <Card
              title={`Forecast for ${station.name ?? station.station_id}`}
              note={<>{place && <>{place} · </>}<StatusChip status={meta.status} /></>}
              className="forecast-card"
            >
              {first ? (
                <>
                  {useFallback && (
                    <p className="lead">
                      This forecast is for modelled PM2.5 in this area, not for this sensor's own readings.
                    </p>
                  )}
                  {meta.reason && <p className="lead">{meta.reason}</p>}
                  <dl className="tiles">
                    <Tile name="Forecast origin" value={format(first.origin)} />
                    <Tile
                      name="Input data cutoff"
                      value={first.input_cutoff ? format(first.input_cutoff) : "Unknown"}
                    />
                    <ForecastSource modelId={first.model_id} />
                  </dl>
                  <ForecastHours rows={data} origin={first.origin} />
                </>
              ) : (
                <Notice title="No forecast available">
                  {meta.reason ?? "No predictions are available for this station."}
                </Notice>
              )}
            </Card>
            {first && <ForecastMetrics modelId={first.model_id} refresh={refresh} />}
          </>
        );
      }}
    </Loaded>
  );
}

function ForecastSource({ modelId }: { modelId: string }) {
  if (modelId.startsWith("persistence:")) {
    return (
      <Tile
        name="Serving policy"
        value="Persistence baseline"
        note={<>Repeats the last complete hour. Version <code>{modelId}</code></>}
      />
    );
  }
  return <Tile name="Serving model" value={<code>{modelId}</code>} />;
}

function ForecastHours({ rows, origin }: { rows: Row[]; origin: string }) {
  const format = useTime();
  const start = Date.parse(origin) + HOUR;
  const times = hours(start, start + FORECAST_HOURS * HOUR);
  const byHorizon = new Map(rows.map((row) => [row.horizon_hours, row]));
  const predictions = times.map((_, index) => byHorizon.get(index + 1) ?? null);

  return (
    <>
      <ForecastTrend times={times} predictions={predictions} />
      <h3>Forecast by hour</h3>
      <Table
        caption="Forecast predictions"
        head={["Hour ending", "Hours ahead", "PM2.5 (µg/m³)", "Status"]}
        rows={predictions.map((row, index) => [
          format(row?.valid_time ?? times[index]),
          index + 1,
          number(row?.prediction_ug_m3),
          row ? <StatusChip status={row.status} /> : "Not published",
        ])}
      />
    </>
  );
}

function ForecastTrend({ times, predictions }: { times: number[]; predictions: (Row | null)[] }) {
  const values = predictions.map((row) => row?.prediction_ug_m3 ?? null);

  if (values.every((value) => value === null)) {
    return <Notice title="No usable predictions">This forecast has no numeric values to plot.</Notice>;
  }
  return (
    <div className="forecast-trend">
      <h3>PM2.5 over the next 24 hours</h3>
      <p className="lead">Shaded hours have no prediction. Open markers indicate a prediction based on degraded inputs.</p>
      <Chart
        label="24-hour PM2.5 forecast"
        unit="µg/m³"
        times={times}
        height={250}
        gaps={values.map((value) => value === null)}
        series={[{
          id: "forecast",
          label: "Predicted PM2.5",
          color: "var(--series-1)",
          values,
          hollow: predictions.map((row) => row?.status === "stale"),
        }]}
        notes={(index) => {
          const timing = `${index + 1} h ahead`;
          const status = predictions[index]?.status;
          if (!status) return [timing, "No prediction was published."];
          if (status === "stale") return [timing, "Input data is degraded."];
          if (status === "unavailable") return [timing, "Prediction unavailable."];
          return [timing];
        }}
      />
    </div>
  );
}
