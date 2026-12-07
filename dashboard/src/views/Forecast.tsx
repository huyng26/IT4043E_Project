import type { Filters } from "../App";
import { url, useApi } from "../api";
import { Table } from "../Chart";
import { number, useTime } from "../format";
import type { Forecast as Row, Reply, Station } from "../types";
import { Card, Loaded, StatusChip } from "../ui";

export function Forecast({ scope, runId, station, refresh }: Filters & { station: Station }) {
  const format = useTime();
  const load = useApi<Reply<Row[]>>(url("/api/v1/forecasts", { scope, run_id: runId, station_id: station.station_id }), refresh);
  return (
    <Loaded load={load} what="forecasts">
      {({ data, meta }) => (
        <Card title={`Forecast for ${station.name ?? station.station_id}`} note={<StatusChip status={meta.status} />}>
          {data.length ? (
            <Table caption="Forecast" head={["For", "Hours ahead", "PM2.5 (µg/m³)", "Made at", "Model"]}
              rows={data.map((f) => [format(f.valid_time), f.horizon_hours, number(f.prediction_ug_m3), format(f.origin), f.model_id])} />
          ) : (
            <div className="unavailable">
              <p>{meta.reason ?? "No forecast is available."}</p>
              <p>No placeholder numbers are shown. When a model is published, this page will list:</p>
              <ul>
                <li>PM2.5 predictions 1 to 24 hours ahead, with the model version</li>
                <li>how fresh the input data was</li>
                <li>the model's error at each horizon, next to a simple persistence baseline</li>
              </ul>
            </div>
          )}
        </Card>
      )}
    </Loaded>
  );
}
