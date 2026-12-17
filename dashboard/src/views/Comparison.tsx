import { useState } from "react";
import { useApi, type Load } from "../api";
import { Chart, Table, hours, present, scale } from "../Chart";
import { HOUR, label, number, percent, useTime } from "../format";
import type { Comparison as Report, ComparisonSummary, PointState, Rate, Reply, Series } from "../types";
import { Card, Loaded, Notice, Select, Tile } from "../ui";

const STATES: Record<PointState, [string, string] | null> = {
  unchanged: null,
  repaired: ["✓", "Repaired"],
  unusable: ["✕", "Not usable"],
  corrected: ["↺", "Corrected to null"],
  quarantined: ["⊘", "Quarantined"],
  omitted: ["○", "Never arrived"],
};

const CHECKS: Record<string, string> = {
  faults_matched_expected: "Every injected fault was handled as expected",
  no_control_false_positives: "Untouched records were left alone",
  duplicates_collapsed: "Duplicates count once",
  no_new_logical_events: "No observation was invented",
  corrections_not_revived: "Withdrawn values stay withdrawn",
  omitted_intervals_missing: "Missing hours stay missing",
  injected_warnings_detected: "Every injected spike and flatline fired its warning",
  no_op_control_equivalent: "Without faults, both runs are equal",
};

export function Comparison({ list, refresh }: { list: Load<Reply<ComparisonSummary[]>>; refresh: number }) {
  const [id, setId] = useState("");
  return (
    <Loaded load={list} what="comparisons">
      {({ data, meta }) => {
        if (!data.length) return <Notice title="No comparison yet">{meta.reason}</Notice>;
        const chosen = data.find((c) => c.comparison_id === id) ?? data[0];
        return <Details key={chosen.comparison_id} id={chosen.comparison_id} refresh={refresh} picker={
          <Select name="Comparison" value={chosen.comparison_id} onChange={setId}
            options={data.map((c) => [c.comparison_id, `${c.comparison_id}${c.synthetic ? " (synthetic)" : ""}`])} />
        } />;
      }}
    </Loaded>
  );
}

const name = (s: Series) => `${label(s.variable)}, ${s.entity_id}${s.domain === "pm25" ? `, ${s.source_id}` : ""}`;

function Details({ id, refresh, picker }: { id: string; refresh: number; picker: React.ReactNode }) {
  const report = useApi<Reply<Report>>(`/api/v1/comparisons/${encodeURIComponent(id)}`, refresh);
  const [chosen, setChosen] = useState(0);
  const [overlay, setOverlay] = useState(false);
  return (
    <>
      <Loaded load={report} what="the comparison">
        {({ data }) => {
          const series = data.series[chosen];
          return (
            <>
              <form className="filters" aria-label="Filters" onSubmit={(event) => event.preventDefault()}>
                {picker}
                {series && <Select name="Series" value={String(chosen)} onChange={(v) => setChosen(Number(v))}
                  options={data.series.map((s, i) => [String(i), name(s)])} />}
                {series && <label className="check"><input type="checkbox" checked={overlay} onChange={(e) => setOverlay(e.target.checked)} /> Show the normal run as reference</label>}
              </form>
              <Overview report={data} />
              {series ? <Pair series={series} overlay={overlay} /> : <Notice title="No matched series">{data.series_reason}</Notice>}
              {series && data.series_reason && <p className="muted">{data.series_reason}</p>}
              <Examples report={data} />
              <Evidence report={data} />
            </>
          );
        }}
      </Loaded>
    </>
  );
}

function rate(r: Rate | null | undefined): { value: string; note: string } {
  if (!r || r.value === null) return { value: "Not assessed", note: r?.reason ?? "Not in this report" };
  return { value: percent(r.value, 1), note: `${number(r.numerator)} of ${number(r.denominator)}` };
}

function Overview({ report }: { report: Report }) {
  const { evaluation: e, corruption: c } = report;
  const controls = Object.values(e.control_false_positives ?? {});
  const wrong = controls.reduce((sum, d) => sum + d.false_positives, 0);
  const all = controls.reduce((sum, d) => sum + d.deliveries, 0);
  const error = e.aggregate_error?.pm25_station_hour_mean;
  const repair = rate(e.repair_accuracy);
  const coverage = rate(e.coverage?.pm25?.retained);
  return (
    <Card title="What cleaning achieved" note={
      <>The same records went through twice: once as received (normal) and once with faults added on purpose (noisy).{" "}
        {report.synthetic && <strong>The input records are synthetic.</strong>}</>
    }>
      <dl className="tiles">
        <Tile hero name="Repairs that restored the value" value={repair.value} note={repair.note} />
        <Tile name="PM2.5 hours kept" value={coverage.value} note={coverage.note} />
        <Tile name="PM2.5 mean error" value={error?.mean_absolute_error == null ? "Not assessed" : `${number(error.mean_absolute_error, 3)} µg/m³`}
          note={error ? error.reason ?? `${error.matched_keys} matched hours` : undefined} />
        <Tile name="False alarms" value={all ? `${wrong} of ${all}` : "Not assessed"} note="Untouched records that changed" />
        {c && <Tile name="Records with faults" value={percent(c.effective_fraction, 1)} note={`${percent(c.selected_fraction)} of rows selected for faults`} />}
      </dl>
      {e.checks && (
        <ul className="checks">
          {Object.entries(e.checks).filter(([, ok]) => ok !== null).map(([key, ok]) => (
            <li key={key}><span aria-hidden="true">{ok ? "✓" : "✕"}</span><span className="visually-hidden">{ok ? "Passed:" : "Failed:"}</span> {CHECKS[key] ?? label(key)}</li>
          ))}
        </ul>
      )}
    </Card>
  );
}

function Pair({ series, overlay }: { series: Series; overlay: boolean }) {
  const format = useTime();
  const points = new Map(series.points.map((p) => [Date.parse(p.time), p]));
  const stamps = [...points.keys()];
  const times = hours(Math.min(...stamps), Math.max(...stamps) + HOUR);
  const at = times.map((t) => points.get(t) ?? null);
  const normal = at.map((p) => p?.normal ?? null);
  const noisy = at.map((p) => p?.noisy ?? null);
  // The raw value is only worth a mark where cleaning changed it.
  const raw = at.map((p) => p && p.noisy_raw !== null && p.noisy_raw !== p.noisy ? p.noisy_raw : null);
  const axis = scale([...present(normal), ...present(noisy)], series.unit === "µg/m³");
  const domain: [number, number] = [axis.min, axis.max];
  const rail = at.map((p) => {
    const state = p && STATES[p.state];
    return state ? { glyph: state[0], label: state[1] } : null;
  });
  const reason = (i: number) => {
    const p = at[i];
    return p ? [...p.repairs, ...p.flags].map(label) : [];
  };
  const received = (i: number) => {
    const p = at[i];
    if (!p || p.state === "omitted") return "Nothing";
    if (p.noisy_raw_text === null) return p.state === "quarantined" ? "Unreadable" : "null";
    return `${typeof p.noisy_raw_text === "string" ? `"${p.noisy_raw_text}"` : number(p.noisy_raw_text, 4)} ${p.noisy_raw_unit ?? ""}`;
  };
  return (
    <div className="columns">
      <Card title="Normal run" note={`${name(series)}, in ${series.unit ?? "source units"}. Processed, no faults added.`}>
        <Chart label="Normal run" unit={series.unit} times={times} domain={domain} gaps={normal.map((v) => v === null)}
          series={[{ id: "normal", label: "Normal", color: "var(--series-1)", values: normal }]}
          table={{ head: ["Hour", `Normal (${series.unit ?? ""})`], rows: times.map((t, i) => [format(t), number(normal[i], 2)]) }} />
      </Card>
      <Card title="Noisy run" note="Same records with faults added, after cleaning. The scale matches the normal run.">
        <Chart label="Noisy run" unit={series.unit} times={times} domain={domain} gaps={noisy.map((v) => v === null)} rail={rail}
          notes={(i) => [`Received: ${received(i)}`, ...reason(i)]}
          series={[
            ...(overlay ? [{ id: "normal", label: "Normal, for reference", color: "var(--series-1)", values: normal, kind: "reference" as const }] : []),
            { id: "noisy", label: "Noisy, cleaned", color: "var(--series-3)", values: noisy },
            { id: "raw", label: "Noisy, raw (where it differs)", color: "var(--series-2)", values: raw, kind: "dots" as const },
          ]}
          table={{
            head: ["Hour", "Normal", "Noisy received", "Noisy cleaned", "Result"],
            rows: times.map((t, i) => [format(t), number(normal[i], 2), received(i), number(noisy[i], 2),
              [rail[i]?.label ?? "Unchanged", ...reason(i)].join(", ")]),
          }} />
        <ul className="legend keys">
          <li><span className="swatch gapkey" aria-hidden="true" /> No usable value</li>
          {Object.values(STATES).filter((s) => s !== null).map(([glyph, text]) => <li key={text}><span aria-hidden="true">{glyph}</span> {text}</li>)}
          <li><span aria-hidden="true">▲</span> Raw value beyond the scale</li>
        </ul>
      </Card>
    </div>
  );
}

function Examples({ report }: { report: Report }) {
  const format = useTime();
  if (!report.examples.length) return null;
  return (
    <Card title="Examples" note="One added fault of each kind, from this controlled experiment.">
      <Table caption="Before and after examples" head={["Fault added", "Where", "Original", "Received", "After cleaning", "Why"]}
        rows={report.examples.map((e) => [
          label(e.fault),
          <>{label(e.variable)}<br /><span className="muted">{e.entity_id}{e.time && `, ${format(e.time)}`}</span></>,
          number(e.reference_value, 2),
          <code>{!e.received_readable ? "unreadable" : e.received_value === null ? "null" : typeof e.received_value === "string" ? `"${e.received_value}"` : number(Number(e.received_value), 4)} {e.received_unit}</code>,
          <strong>{e.processed_value === null ? (e.disposition === "quarantined" ? "Quarantined" : "No value") : number(e.processed_value, 2)}</strong>,
          [...(e.reason ? [e.reason] : []), ...e.repairs, ...e.flags].map(label).join(", "),
        ])} />
    </Card>
  );
}

function Evidence({ report }: { report: Report }) {
  const { evaluation: e } = report;
  return (
    <div className="columns">
      <Card title="Faults handled" note="How many added faults got exactly the expected treatment.">
        <Table caption="Faults handled" head={["Fault", "Source", "Added", "As expected"]}
          rows={(e.faults ?? []).map((f) => [label(f.fault), label(f.domain), f.faulted, percent(f.match_rate.value)])} />
      </Card>
      <Card title="Coverage and error" note="Noisy run compared with the normal run. The normal run is a control, not ground truth.">
        <Table caption="Coverage and error" head={["Measure", "Normal usable", "Noisy usable", "Kept", "Mean error"]}
          rows={Object.entries(e.coverage ?? {}).map(([key, c]) => {
            const error = e.aggregate_error?.[key === "pm25" ? "pm25_station_hour_mean" : key];
            return [label(key.replace("weather:", "")), c.normal_usable, c.noisy_usable, rate(c.retained).value, error?.mean_absolute_error == null ? "Not assessed" : number(error.mean_absolute_error, 3)];
          })} />
        {report.natural_defects && (
          <p className="muted">Defects already in the source: {Object.entries(report.natural_defects).map(([d, n]) =>
            `${label(d)} ${n.flagged} flagged and ${n.quarantined} quarantined of ${n.records}`).join("; ")}.</p>
        )}
        <p className="muted">Rules {report.rule_version}, faults from {report.injector_version ?? "unknown injector"}, profile {report.profile}, seed {report.seed}, {e.evaluation_version}.
          {report.snapshot_id && <> Snapshot <code>{report.snapshot_id.slice(0, 12)}</code>.</>}</p>
      </Card>
    </div>
  );
}
