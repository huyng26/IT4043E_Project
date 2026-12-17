import { useEffect, useId, useMemo, useRef, useState, type ReactNode } from "react";
import type { Load } from "./api";
import { stationLabel, stationPlace, stationSearchText } from "./format";
import type { Meta, Station, Status } from "./types";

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

const MAX_STATION_RESULTS = 80;

export function StationPicker({ stations, value, onChange }: {
  stations: Station[]; value: Station | null; onChange: (stationId: string) => void;
}) {
  const inputId = useId();
  const listId = useId();
  const wrapRef = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [activeIndex, setActiveIndex] = useState(0);

  useEffect(() => {
    const onPointerDown = (event: MouseEvent) => {
      if (wrapRef.current && !wrapRef.current.contains(event.target as Node)) {
        setOpen(false);
        setQuery("");
      }
    };
    document.addEventListener("mousedown", onPointerDown);
    return () => document.removeEventListener("mousedown", onPointerDown);
  }, []);

  const matches = useMemo(() => {
    const term = query.trim().toLowerCase();
    if (!term) return stations;
    const prefix: Station[] = [];
    const rest: Station[] = [];
    for (const s of stations) {
      const name = (s.name ?? s.station_id).toLowerCase();
      const city = (s.locality ?? "").toLowerCase();
      if (name.startsWith(term) || city.startsWith(term)) {
        prefix.push(s);
      } else if (stationSearchText(s).includes(term)) {
        rest.push(s);
      }
    }
    return [...prefix, ...rest];
  }, [stations, query]);

  const shown = useMemo(() => matches.slice(0, MAX_STATION_RESULTS), [matches]);
  const boundedIndex = shown.length ? Math.min(activeIndex, shown.length - 1) : -1;

  const pick = (station: Station) => {
    onChange(station.station_id);
    setOpen(false);
    setQuery("");
  };

  return (
    <div className="field combobox" ref={wrapRef}>
      <label htmlFor={inputId}>Station</label>
      <div className="combobox-control">
        <input
          id={inputId}
          type="text"
          role="combobox"
          aria-expanded={open}
          aria-autocomplete="list"
          aria-controls={listId}
          aria-activedescendant={open && boundedIndex >= 0 ? `${listId}-${boundedIndex}` : undefined}
          placeholder="Search station, city, or nation…"
          value={open ? query : (value ? stationLabel(value) : "")}
          onFocus={() => {
            setOpen(true);
            setQuery("");
            setActiveIndex(0);
          }}
          onChange={(event) => {
            setOpen(true);
            setQuery(event.target.value);
            setActiveIndex(0);
          }}
          onKeyDown={(event) => {
            if (event.key === "ArrowDown") {
              event.preventDefault();
              if (!open) {
                setOpen(true);
                setQuery("");
              } else if (shown.length) {
                setActiveIndex((i) => (i + 1) % shown.length);
              }
            } else if (event.key === "ArrowUp") {
              event.preventDefault();
              if (open && shown.length) {
                setActiveIndex((i) => (i - 1 + shown.length) % shown.length);
              }
            } else if (event.key === "Enter" && open && boundedIndex >= 0) {
              event.preventDefault();
              pick(shown[boundedIndex]);
            } else if (event.key === "Escape") {
              setOpen(false);
              setQuery("");
            } else if (event.key === "Tab") {
              setOpen(false);
              setQuery("");
            }
          }}
        />
        {open && query && (
          <button
            type="button"
            className="combobox-clear"
            aria-label="Clear search"
            onMouseDown={(event) => {
              event.preventDefault();
              setQuery("");
              setActiveIndex(0);
            }}
          >
            ×
          </button>
        )}
      </div>
      {open && (
        <div className="combobox-menu">
          <p className="combobox-meta">
            {matches.length === 0
              ? "No matching station, city, or nation"
              : shown.length < matches.length
                ? `Showing ${shown.length} of ${matches.length} matching stations — keep typing to narrow`
                : `${matches.length} of ${stations.length} stations`}
          </p>
          {shown.length > 0 && (
            <ul id={listId} role="listbox" aria-label="Matching stations">
              {shown.map((s, index) => {
                const place = stationPlace(s);
                const selected = value?.station_id === s.station_id;
                const active = index === boundedIndex;
                return (
                  <li
                    key={s.station_id}
                    id={`${listId}-${index}`}
                    role="option"
                    aria-selected={selected}
                    className={`combobox-option${active ? " is-active" : ""}${selected ? " is-selected" : ""}`}
                    onMouseEnter={() => setActiveIndex(index)}
                    onMouseDown={(event) => {
                      event.preventDefault();
                      pick(s);
                    }}
                  >
                    <span className="combobox-title">{s.name ?? s.station_id}</span>
                    <span className="combobox-sub muted">
                      {place ? `${place} · ${s.station_id}` : s.station_id}
                    </span>
                  </li>
                );
              })}
            </ul>
          )}
        </div>
      )}
    </div>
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
