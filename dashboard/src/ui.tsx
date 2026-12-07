import type { ReactNode } from "react";
import type { Load } from "./api";
import type { Meta, Status } from "./types";

const STATUS: Record<Status, [string, string]> = {
  ready: ["✓", "Up to date"],
  empty: ["○", "No data"],
  stale: ["◷", "Stale"],
  recomputing: ["↻", "Recomputing"],
  unavailable: ["–", "Unavailable"],
  failed: ["✕", "Failed"],
};

export function StatusChip({ status }: { status: Status }) {
  const [glyph, text] = STATUS[status];
  return <span className={`chip is-${status}`}><span aria-hidden="true">{glyph}</span> {text}</span>;
}

export function Card({ title, note, children, className = "" }: { title: string; note?: ReactNode; children: ReactNode; className?: string }) {
  return (
    <section className={`card ${className}`} aria-label={title}>
      <header>
        <h2>{title}</h2>
        {note && <p>{note}</p>}
      </header>
      {children}
    </section>
  );
}

export function Tile({ name, value, unit, note, hero }: { name: string; value: ReactNode; unit?: string; note?: ReactNode; hero?: boolean }) {
  return (
    <div className={hero ? "tile hero" : "tile"}>
      <dt>{name}</dt>
      <dd>
        <span className="value">{value}{unit && <span className="unit"> {unit}</span>}</span>
        {note && <span className="note">{note}</span>}
      </dd>
    </div>
  );
}

export function Notice({ title, children, kind = "empty" }: { title: string; children?: ReactNode; kind?: "empty" | "error" | "info" }) {
  return (
    <div className={`notice ${kind}`} role={kind === "error" ? "alert" : undefined}>
      <strong>{title}</strong>
      {children && <p>{children}</p>}
    </div>
  );
}

/** Loading and error states; children get the data, dimmed while it refreshes. */
export function Loaded<T>({ load, what, children }: { load: Load<T>; what: string; children: (data: T) => ReactNode }) {
  if (load.error) return <Notice kind="error" title={`Could not load ${what}`}>{load.error.message}</Notice>;
  if (load.data === null) return <p className="loading" role="status">Loading {what}…</p>;
  return <div aria-busy={load.loading}>{children(load.data)}</div>;
}

export function Provenance({ meta }: { meta: Meta }) {
  const parts: [string, string][] = [
    ["Rules", meta.rule_version ?? "unknown"],
    ["Batch generation", meta.generation_id ?? "none"],
    ["Cutoff", meta.cutoff_id ?? "unknown"],
    ["Processing delay", meta.processing_lag_seconds == null ? "not recorded" : `${meta.processing_lag_seconds} s`],
  ];
  return (
    <dl className="provenance">
      {parts.map(([name, value]) => <div key={name}><dt>{name}</dt><dd>{value}</dd></div>)}
    </dl>
  );
}

export function Select({ name, value, onChange, options }: {
  name: string; value: string; onChange: (value: string) => void; options: [string, string][];
}) {
  return (
    <label className="field">
      <span>{name}</span>
      <select value={value} onChange={(event) => onChange(event.target.value)}>
        {options.map(([key, text]) => <option key={key} value={key}>{text}</option>)}
      </select>
    </label>
  );
}

/** Ranked horizontal bars for overlapping counts. */
export function Bars({ counts, text, onPick, picked }: {
  counts: Record<string, number>; text: (code: string) => string; onPick?: (code: string) => void; picked?: string;
}) {
  const rows = Object.entries(counts).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
  if (!rows.length) return <p className="muted">None</p>;
  const most = rows[0][1];
  return (
    <ul className="bars">
      {rows.map(([code, count]) => (
        <li key={code}>
          {onPick ? (
            <button type="button" aria-pressed={picked === code} onClick={() => onPick(picked === code ? "" : code)}>{text(code)}</button>
          ) : <span>{text(code)}</span>}
          <span className="track" aria-hidden="true"><span style={{ width: `${(count / most) * 100}%` }} /></span>
          <span className="count">{count}</span>
        </li>
      ))}
    </ul>
  );
}
