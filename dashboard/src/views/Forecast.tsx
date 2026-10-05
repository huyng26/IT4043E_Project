import type { Filters } from "../App";
import { url, useApi } from "../api";
import { Table } from "../Chart";
import { number, useTime } from "../format";
import type { Forecast as Row, Reply, Station } from "../types";
import { Card, Loaded, Notice, StatusChip, Tile } from "../ui";

export function Forecast({ scope, runId, station, refresh }: Filters & { station: Station }) {
  const format = useTime();
  const load = useApi<Reply<Row[]>>(url("/api/v1/forecasts", { scope, run_id: runId, station_id: station.station_id }), refresh);
  return (
    <Loaded load={load} what="forecasts">
      {({ data, meta }) => {
        const first = data[0];
        return (
          <Card title={`Forecast for ${station.name ?? station.station_id}`} note={<StatusChip status={meta.status} />}>
            {first ? (
              <>
                {meta.reason && <p className="lead">{meta.reason}</p>}
                <dl className="tiles">
                  <Tile name="Forecast origin" value={format(first.origin)} />
                  <Tile name="Input data cutoff" value={first.input_cutoff ? format(first.input_cutoff) : "Unknown"} />
                  <Tile name="Serving model" value={<code>{first.model_id}</code>} />
                </dl>
                <Table caption="Forecast predictions" head={["Hour ending", "Hours ahead", "PM2.5 (µg/m³)", "Status"]}
                  rows={data.map((f) => [format(f.valid_time), f.horizon_hours, number(f.prediction_ug_m3),
                    <StatusChip status={f.status} />])} />
              </>
            ) : (
              <Notice title="No forecast available">{meta.reason ?? "No predictions are available for this station."}</Notice>
            )}
          </Card>
        );
      }}
    </Loaded>
  );
}
