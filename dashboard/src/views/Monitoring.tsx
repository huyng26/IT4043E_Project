import type { Filters } from "../App";
import { getAllPages, getPm25History, url, useApi } from "../api";
import { Chart, hours, segments } from "../Chart";
import { HOUR, duration, label, number, percent, stationPlace, useTime } from "../format";
import type { Latest, Pm25Row, Reply, Station, WeatherRow } from "../types";
import { Card, Loaded, Notice, Provenance, StatusChip, Tile } from "../ui";
import { StationMap } from "./StationMap";

type Props = Filters & {
  station: Station;
  catalog: Station[];
  nation?: string;
  onChooseStation: (stationId: string) => void;
};

// Priority order of the combined city series (database/fusion.py).
const SOURCES = [
  { id: "openaq", label: "OpenAQ (measured)", color: "var(--series-1)" },
  { id: "waqi", label: "WAQI (measured)", color: "var(--series-3)" },
  { id: "open-meteo-aq", label: "Open-Meteo (model estimate)", color: "var(--series-2)" },
];

const WEATHER = ["temperature_2m", "relative_humidity_2m", "wind_speed_10m"];

export function Monitoring({
  scope,
  runId,
  station,
  days,
  refresh,
  catalog,
  nation = "",
  onChooseStation,
}: Props) {
  const format = useTime();
  const base = `/api/v1/stations/${encodeURIComponent(station.station_id)}`;
  const latest = useApi<Reply<Latest>>(url(`${base}/latest`, { scope, run_id: runId }), refresh);

  // A live window ends now, so silence shows. A frozen run ends at its newest hour.
  const newest = latest.data?.data.latest_observation;
  const end = scope === "live"
    ? Math.ceil(Date.now() / HOUR) * HOUR
    : newest ? Date.parse(newest.hour_start) + HOUR : null;
  const start = end === null ? null : end - days * 24 * HOUR;
  const window = start === null ? null : { start: new Date(start).toISOString(), end: new Date(end!).toISOString() };
  const ready = latest.data && window;
  // Live data fills gaps from the other sources of the city point. An experiment
  // run keeps the station's own series, so that injected faults stay visible.
  const combined = scope === "live" && !!station.weather_location_id;
  const history = useApi<Reply<Pm25Row[]>>(
    !ready ? null
      : combined ? url(`/api/v1/cities/${encodeURIComponent(station.weather_location_id!)}/history`, { scope, run_id: runId, ...window })
        : url(`${base}/history`, { scope, run_id: runId, ...window, limit: 1000 }),
    refresh, getPm25History);
  const weather = useApi<Reply<WeatherRow[]>>(
    ready && station.weather_location_id
      ? url("/api/v1/weather", { scope, run_id: runId, location_id: station.weather_location_id, ...window, limit: 1000 })
      : null, refresh, getAllPages);

  const readings = (
    <Loaded load={latest} what={`data for ${station.name ?? station.station_id}`}>
      {({ data, meta }) => {
        const { latest_observation: observed, latest_usable: usable } = data;
        const place = stationPlace(station);
        return (
          <>
            <Card title={station.name ?? station.station_id}
              note={<>{place && <>{place} · </>}<StatusChip status={meta.status} /> {meta.status !== "ready" && meta.reason}</>}>
              <dl className="tiles">
                <Tile hero name="Latest usable PM2.5" value={number(usable?.value_ug_m3)} unit={usable ? "µg/m³" : undefined}
                  note={usable ? `Hour from ${format(usable.hour_start)}` : "No usable value yet"} />
                <Tile name="Latest observation" value={!observed ? "None" : observed.usable ? `${number(observed.value_ug_m3)} µg/m³` : "Not usable"}
                  note={!observed ? undefined : observed.usable ? format(observed.hour_start) : label(observed.reason ?? "no reason given")} />
                <Tile name="Source age" value={duration(meta.source_age_seconds)}
                  note={meta.source_age_seconds == null ? meta.source_age_reason : "Since the observed hour ended"} />
                <Tile name="Sensor coverage" value={observed?.coverage == null ? "Unknown" : percent(observed.coverage)}
                  note={observed?.coverage == null ? observed?.coverage_reason : `${observed.observation_count} observation${observed.observation_count === 1 ? "" : "s"} in the hour`} />
                <Tile name="Processed by" value={observed?.execution === "speed" ? "Speed layer" : observed?.execution === "batch" ? "Batch" : observed?.execution === "scan" ? "Hourly scan" : "Unknown"}
                  note={observed?.execution === "speed" ? "Provisional until the next batch" : observed?.execution === "scan" ? "Not quality-checked" : observed?.rule_version ?? undefined} />
              </dl>
            </Card>
            {!window ? <Notice title="No observations in this run" /> : (
              <Loaded load={history} what="hourly history">
                {(reply) => <History reply={reply} last={observed?.hour_start} start={start!} end={end!} station={station} combined={combined} />}
              </Loaded>
            )}
            {station.weather_location_id && window && (
              <Loaded load={weather} what="weather">
                {(reply) => <Weather reply={reply} start={start!} end={end!} />}
              </Loaded>
            )}
          </>
        );
      }}
    </Loaded>
  );

  return (
    <>
      <StationMap
        key={runId ?? scope}
        stations={catalog}
        selected={station}
        latest={latest}
        nation={nation}
        onChoose={onChooseStation}
      />
      {readings}
    </>
  );
}

function History({ reply, last, start, end, station, combined }: {
  reply: Reply<Pm25Row[]>; last?: string; start: number; end: number; station: Station; combined: boolean;
}) {
  const format = useTime();
  const byHour = new Map(reply.data.map((row) => [Date.parse(row.hour_start), row]));
  const times = hours(start, end);
  const rows = times.map((t) => byHour.get(t) ?? null);
  const values = rows.map((row) => (row?.usable ? row.value_ug_m3 : null));
  const provisional = rows.map((row) => row?.execution === "speed" || row?.execution === "scan");
  // The hour still in progress is not missing yet.
  const now = Date.now();
  const missing = times.map((t, i) => values[i] === null && t + HOUR <= now);
  const explain = (row: Pm25Row | null) => row === null ? "No observation arrived"
    : row.status === "recomputing" ? "Recomputing"
      : row.usable ? "" : label(row.reason ?? "value not usable");
  const warn = (row: Pm25Row | null) => row?.warnings.length ? `Warning: ${row.warnings.map((w) => label(typeof w === "string" ? w : "statistical warning").toLowerCase()).join(", ")}` : "";
  // A city point can have several OpenAQ stations; never pass one off as another.
  const origin = (row: Pm25Row | null) => {
    if (!row?.source) return "–";
    const name = SOURCES.find((s) => s.id === row.source)?.label ?? row.source;
    const neighbour = station.station_id.startsWith(`${row.source}:`) && row.source_station_id !== station.station_id;
    return neighbour ? `${name}, nearby station ${row.source_station_id}` : name;
  };
  const series = !combined
    ? [{ id: "pm25", label: "PM2.5", color: "var(--series-1)", values, hollow: provisional }]
    : SOURCES.filter((s) => rows.some((row) => row?.usable && row.source === s.id))
      .map((s) => ({ ...s, values: values.map((v, i) => (rows[i]?.source === s.id ? v : null)), hollow: provisional }));
  const path = (row: Pm25Row | null) => row?.execution === "speed" ? "Speed layer, provisional" : row?.execution === "batch" ? "Batch" : row?.execution === "scan" ? "Hourly scan, not quality-checked" : "–";
  const rail = rows.map((row, i) => {
    if (row?.status === "recomputing") return { glyph: "↻", label: "Recomputing: a newer input arrived" };
    if (row && !row.usable) return { glyph: "✕", label: `Not usable: ${explain(row)}` };
    if (row && warn(row)) return { glyph: "⚠", label: `${warn(row)}. The value is kept.` };
    return missing[i] && !row ? { glyph: "○", label: "No observation arrived" } : null;
  });
  if (!reply.data.length)
    return <Card title="Hourly PM2.5"><Notice title="No observations in this period">{
      last && Date.parse(last) < start
        ? `The last hourly value of this station is from ${format(last)}. Choose a longer period to see it.`
        : reply.meta.reason}</Notice></Card>;

  const gaps = segments(missing.map((m, i) => (m && !rows[i] ? 1 : null)));
  const events = rows.map((row, i) => ({ row, i, mark: rail[i] })).filter((e) => e.row && e.mark);
  return (
    <>
      <Card title="Hourly PM2.5" note={combined
        ? "One value per hour in µg/m³ for the station's city point: OpenAQ first, then WAQI, then the Open-Meteo model estimate. The color shows the source. Shaded hours have no usable value from any source."
        : "Station mean in µg/m³. Shaded hours have no usable value, and the line stops there."}>
        <Chart
          label="Hourly PM2.5" unit="µg/m³" times={times} gaps={missing} rail={rail.some(Boolean) ? rail : undefined} height={300}
          series={series} exclusive={combined}
          notes={(i) => rows[i] ? [...(combined ? [`Source: ${origin(rows[i])}`] : []), path(rows[i])] : []}
          table={{
            head: ["Hour", "PM2.5 (µg/m³)", ...(combined ? ["Source"] : []), "Status", "Coverage", "Processed by", "Rules"],
            rows: times.map((t, i) => {
              const row = rows[i];
              return [format(t), number(values[i]), ...(combined ? [origin(row)] : []), missing[i] || row ? explain(row) || warn(row) || "OK" : "In progress",
                row?.coverage == null ? row?.coverage_reason ?? "–" : percent(row.coverage), path(row), row?.rule_version ?? "–"];
            }).reverse(),
          }}
        />
        <ul className="legend keys">
          <li><span className="swatch gapkey" aria-hidden="true" /> No usable value</li>
          <li><span className="swatch hollow" aria-hidden="true" /> Provisional (speed layer or hourly scan)</li>
          <li><span aria-hidden="true">○</span> No observation arrived</li>
          <li><span aria-hidden="true">↻</span> Recomputing</li>
          <li><span aria-hidden="true">✕</span> Received but not usable</li>
          <li><span aria-hidden="true">⚠</span> Unusual value, kept</li>
        </ul>
        <Provenance meta={reply.meta} />
      </Card>
      {(events.length > 0 || gaps.length > 0) && (
        <Card title="Hours to check">
          <ul className="events">
            {[...events.map((e) => ({ at: times[e.i], text: format(times[e.i]), mark: e.mark! })),
              ...gaps.map(([a, b]) => ({
                at: times[a],
                text: a === b ? format(times[a]) : `${format(times[a])} to ${format(times[b] + HOUR)}`,
                mark: { glyph: "○", label: `No observation arrived (${b - a + 1} h)` },
              }))].sort((x, y) => y.at - x.at).slice(0, 12).map((e) => (
              <li key={`${e.at}${e.mark.glyph}`}>
                <span className="glyph" aria-hidden="true">{e.mark.glyph}</span>
                <span>{e.mark.label}</span>
                <span className="muted">{e.text}</span>
              </li>
            ))}
          </ul>
        </Card>
      )}
    </>
  );
}

function Weather({ reply, start, end }: { reply: Reply<WeatherRow[]>; start: number; end: number }) {
  const format = useTime();
  if (!reply.data.length) return <Card title="Weather"><Notice title="No weather in this period" /></Card>;
  const times = hours(start, end);
  // One model at a time: different models are different estimates, not one series.
  const model = reply.data[0].model;
  const byHour = new Map<number, WeatherRow>();
  for (const row of reply.data) {
    if (row.model !== model) continue;
    const t = Date.parse(row.valid_time);
    const old = byHour.get(t);
    if (!old || (row.available_at ?? "") > (old.available_at ?? "")) byHour.set(t, row);
  }
  const names = [...WEATHER.filter((n) => reply.data.some((r) => r.variables[n]))];
  return (
    <Card title="Weather" note={`Modeled weather (${model}) for the station's grid point, fetched ${duration(reply.meta.source_age_seconds)} ago.`}>
      <div className="multiples">
        {names.map((name) => {
          const cells = times.map((t) => byHour.get(t)?.variables[name]);
          const unit = cells.find((c) => c?.unit)?.unit ?? null;
          const values = cells.map((c) => (c?.usable ? c.value : null));
          return (
            <div key={name}>
              <h3>{label(name)} <span className="muted">{unit}</span></h3>
              <Chart label={label(name)} unit={unit} times={times} height={150} gaps={values.map((v) => v === null)}
                series={[{ id: name, label: label(name), color: "var(--series-1)", values }]}
                notes={(i) => (cells[i]?.flags ?? []).map(label)}
                table={{
                  head: ["Hour", unit ? `Value (${unit})` : "Value", "Quality"],
                  rows: times.map((t, i) => [format(t), number(values[i]), cells[i] ? cells[i].flags.map(label).join(", ") || "OK" : "No value"]).reverse(),
                }} />
            </div>
          );
        })}
      </div>
    </Card>
  );
}
