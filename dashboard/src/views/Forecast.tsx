import type { Filters } from "../App";
import { url, useApi } from "../api";
import { Chart, Table, hours } from "../Chart";
import { HOUR, number, useTime } from "../format";
import type { Forecast as Row, Reply, Station } from "../types";
import { Card, Loaded, Notice, StatusChip, Tile } from "../ui";
import { ForecastMetrics } from "./ForecastMetrics";

export function Forecast({ scope, runId, station, refresh }: Filters & { station: Station }) {
  const format = useTime();
  const load = useApi<Reply<Row[]>>(url("/api/v1/forecasts", { scope, run_id: runId, station_id: station.station_id }), refresh);
  return (
    <Loaded load={load} what="forecasts">
      {({ data, meta }) => {
        const first = data[0];
        return (
          <>
            <Card title={`Forecast for ${station.name ?? station.station_id}`} note={<StatusChip status={meta.status} />}
              className="forecast-card">
              {first ? (
                <>
                  {meta.reason && <p className="lead">{meta.reason}</p>}
                  <dl className="tiles">
                    <Tile name="Forecast origin" value={format(first.origin)} />
                    <Tile name="Input data cutoff" value={first.input_cutoff ? format(first.input_cutoff) : "Unknown"} />
                    <ForecastSource modelId={first.model_id} />
                  </dl>
                  <ForecastTrend rows={data} origin={first.origin} />
                  <h3>Forecast by hour</h3>
                  <Table caption="Forecast predictions" head={["Hour ending", "Hours ahead", "PM2.5 (µg/m³)", "Status"]}
                    rows={data.map((f) => [format(f.valid_time), f.horizon_hours, number(f.prediction_ug_m3),
                      <StatusChip status={f.status} />])} />
                </>
              ) : (
                <Notice title="No forecast available">{meta.reason ?? "No predictions are available for this station."}</Notice>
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
    return <Tile name="Serving policy" value="Persistence baseline"
      note={<>Repeats the last complete hour. Version <code>{modelId}</code></>} />;
  }
  return <Tile name="Serving model" value={<code>{modelId}</code>} />;
}

function ForecastTrend({ rows, origin }: { rows: Row[]; origin: string }) {
  const start = Date.parse(origin) + HOUR;
  const times = hours(start, start + 24 * HOUR);
  const byHorizon = new Map(rows.map((row) => [row.horizon_hours, row]));
  const predictions = times.map((_, index) => byHorizon.get(index + 1) ?? null);
  const values = predictions.map((row) => row?.prediction_ug_m3 ?? null);

  if (values.every((value) => value === null)) {
    return <Notice title="No usable predictions">This forecast has no numeric values to plot.</Notice>;
  }
  return (
    <div className="forecast-trend">
      <h3>PM2.5 over the next 24 hours</h3>
      <p className="lead">Shaded hours have no prediction. Open markers indicate a prediction based on degraded inputs.</p>
      <Chart label="24-hour PM2.5 forecast" unit="µg/m³" times={times} height={250}
        gaps={values.map((value) => value === null)}
        series={[{ id: "forecast", label: "Predicted PM2.5", color: "var(--series-1)", values,
          hollow: predictions.map((row) => row?.status === "stale") }]}
        notes={(index) => {
          const row = predictions[index];
          const detail = !row ? "No prediction was published." : row.status === "stale"
            ? "Input data is degraded." : row.status === "unavailable" ? "Prediction unavailable." : null;
          return [`${index + 1} h ahead`, ...(detail ? [detail] : [])];
        }} />
    </div>
  );
}
