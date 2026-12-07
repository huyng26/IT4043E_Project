import { useEffect, useState } from "react";
import type { Filters } from "../App";
import { getJson, url, useApi } from "../api";
import { label, number, percent, useTime } from "../format";
import type { DomainSummary, QualityRecord, Reply } from "../types";
import { Bars, Card, Loaded, Notice, Select, Tile } from "../ui";

const DOMAINS: [string, string][] = [["", "PM2.5 and weather"], ["pm25", "PM2.5"], ["weather", "Weather"]];
const KINDS: [string, string][] = [["", "All kinds"], ["repair", "Repaired"], ["quarantine", "Quarantined"], ["flag", "Flagged"]];

export function Quality({ scope, runId, refresh }: Filters) {
  const [domain, setDomain] = useState("");
  const [kind, setKind] = useState("");
  const [reason, setReason] = useState("");
  const summary = useApi<Reply<{ domains: Record<string, DomainSummary> }>>(
    url("/api/v1/quality/summary", { scope, run_id: runId }), refresh);
  const target = url("/api/v1/quality/records", { scope, run_id: runId, domain, kind, reason, limit: 25 });

  function drill(nextDomain: string, nextKind: string, code: string) {
    setDomain(nextDomain);
    setKind(code ? nextKind : "");
    setReason(code);
  }
  return (
    <>
      <Loaded load={summary} what="the quality summary">
        {({ data, meta }) => meta.status === "empty" ? <Notice title="No quality data yet">{meta.reason}</Notice> : (
          <>
            <p className="lead">
              Every delivery is either accepted or quarantined. Repairs and flags can overlap on one delivery, so they do
              not add up to the total. Rules: <strong>{meta.rule_version ?? "unknown"}</strong>. Select a bar to see examples.
            </p>
            <div className="columns">
              {Object.entries(data.domains).map(([name, d]) => (
                <Card key={name} title={label(name)}>
                  <dl className="tiles">
                    <Tile name="Deliveries" value={number(d.deliveries)} />
                    <Tile name="Accepted" value={number(d.accepted)} note={`${number(d.usable)} usable`} />
                    <Tile name="Quarantined" value={number(d.quarantined)} />
                    <Tile name="Coverage" value={d.coverage === null ? "Unknown" : percent(d.coverage)} note={d.coverage_reason} />
                  </dl>
                  {d.deliveries > 0 && (
                    <div className="split" role="img" aria-label={`${d.accepted} accepted, ${d.quarantined} quarantined`}>
                      {d.accepted > 0 && <span style={{ flexGrow: d.accepted }} className="accepted" />}
                      {d.quarantined > 0 && <span style={{ flexGrow: d.quarantined }} className="quarantined" />}
                    </div>
                  )}
                  <ul className="legend"><li><span className="swatch accepted" aria-hidden="true" /> Accepted</li><li><span className="swatch quarantined" aria-hidden="true" /> Quarantined</li></ul>
                  <h3>Repairs</h3>
                  <Bars counts={d.repairs} text={label} picked={domain === name ? reason : ""} onPick={(code) => drill(name, "repair", code)} />
                  <h3>Flags</h3>
                  <Bars counts={d.flags} text={label} picked={domain === name ? reason : ""} onPick={(code) => drill(name, "flag", code)} />
                  <h3>Quarantine reasons</h3>
                  <Bars counts={d.quarantine_reasons} text={label} picked={domain === name ? reason : ""} onPick={(code) => drill(name, "quarantine", code)} />
                </Card>
              ))}
            </div>
          </>
        )}
      </Loaded>
      <Card title="Examples" note="What was received and what the rules made of it.">
        <div className="filters">
          <Select name="Source" value={domain} onChange={(v) => { setDomain(v); setReason(""); }} options={DOMAINS} />
          <Select name="Kind" value={kind} onChange={(v) => { setKind(v); setReason(""); }} options={KINDS} />
          {reason && <button type="button" onClick={() => setReason("")}>{label(reason)} <span aria-hidden="true">✕</span><span className="visually-hidden">, remove filter</span></button>}
        </div>
        <Records key={target} target={target} />
      </Card>
    </>
  );
}

// Not refreshed in the background: that would discard the pages already opened.
function Records({ target }: { target: string }) {
  const first = useApi<Reply<QualityRecord[]>>(target);
  const [more, setMore] = useState<{ rows: QualityRecord[]; cursor: string | null; busy: boolean; error: string | null } | null>(null);
  const [controller] = useState(() => ({ current: null as AbortController | null }));
  useEffect(() => () => controller.current?.abort(), [controller]);

  async function load(cursor: string) {
    const abort = (controller.current = new AbortController());
    const rows = more?.rows ?? [];
    setMore({ rows, cursor, busy: true, error: null });
    try {
      const reply = await getJson<Reply<QualityRecord[]>>(`${target}&cursor=${encodeURIComponent(cursor)}`, abort.signal);
      setMore({ rows: [...rows, ...reply.data], cursor: reply.page?.next_cursor ?? null, busy: false, error: null });
    } catch (error) {
      if (!abort.signal.aborted) setMore({ rows, cursor, busy: false, error: (error as Error).message });
    }
  }
  return (
    <Loaded load={first} what="examples">
      {(reply) => {
        const rows = [...reply.data, ...(more?.rows ?? [])];
        const cursor = more ? more.cursor : reply.page?.next_cursor;
        return (
          <>
            {rows.length === 0 && <Notice title={cursor ? "No match so far" : "No matching examples"}>{reply.meta.reason}</Notice>}
            <ul className="records">{rows.map((r) => <Record key={r.record_id} record={r} />)}</ul>
            {more?.error && <Notice kind="error" title="Could not load more">{more.error}</Notice>}
            {cursor && <button type="button" disabled={more?.busy} onClick={() => load(cursor)}>{more?.busy ? "Loading…" : "Load more"}</button>}
          </>
        );
      }}
    </Loaded>
  );
}

function Record({ record: r }: { record: QualityRecord }) {
  const format = useTime();
  const verdict = r.disposition === "quarantined" ? "Quarantined" : r.usable ? "Usable" : "Not usable";
  return (
    <li className="record">
      <div className="who">
        <strong>{label(r.domain)}</strong>
        <span>{r.station_id ?? r.location_id ?? "Unknown source"}</span>
        <span className="muted">{r.event_time ? format(r.event_time) : "No trusted time"}</span>
      </div>
      <div className="what">
        {r.fields.map((f) => (
          <div key={f.name} className="change">
            {r.domain === "weather" && <span className="muted">{label(f.name)}</span>}
            <code>{f.received_value === null ? "null" : typeof f.received_value === "string" ? `"${f.received_value}"` : String(f.received_value)} {f.received_unit}</code>
            <span aria-hidden="true">→</span><span className="visually-hidden">became</span>
            <strong>{f.canonical_value === null ? "no value" : `${number(f.canonical_value, 2)} ${f.canonical_unit ?? ""}`}</strong>
          </div>
        ))}
        {r.disposition === "quarantined" && <span>{label(r.reason ?? "unknown")}{r.detail && <span className="muted"> · {r.detail}</span>}</span>}
        <div className="tags">
          {r.repairs.map((x) => <span key={x} className="tag">{label(x)}</span>)}
          {r.flags.map((x) => <span key={x} className="tag flag">⚑ {label(x)}</span>)}
        </div>
      </div>
      <span className="verdict">{verdict}</span>
    </li>
  );
}
