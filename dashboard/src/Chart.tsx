import { useEffect, useId, useRef, useState, type KeyboardEvent, type ReactNode } from "react";
import { HOUR, number, useTime } from "./format";

export interface ChartSeries {
  id: string;
  label: string;
  color: string;
  /** One value per hour of `times`; null is a gap and is never bridged. */
  values: (number | null)[];
  kind?: "line" | "dots" | "reference";
  /** Hours drawn with a hollow marker, such as provisional values. */
  hollow?: boolean[];
}

export interface RailMark {
  glyph: string;
  label: string;
}

export interface ChartProps {
  label: string;
  unit: string | null;
  /** Consecutive hours, in epoch milliseconds. */
  times: number[];
  series: ChartSeries[];
  /** Hours shaded as having no usable value. */
  gaps?: boolean[];
  /** Symbols under the plot for hours that need explaining. */
  rail?: (RailMark | null)[];
  /**
   * At most one series has a value per hour: together they are one line that changes
   * color. Neighbouring hours are joined across series; the tooltip names only one.
   */
  exclusive?: boolean;
  domain?: [number, number];
  height?: number;
  /** Extra tooltip lines for an hour. */
  notes?: (index: number) => string[];
  table?: { head: string[]; rows: ReactNode[][] };
}

/** Runs of consecutive non-null values, as [first, last] indexes. */
export function segments(values: (number | null)[]): [number, number][] {
  const runs: [number, number][] = [];
  values.forEach((value, i) => {
    if (value === null) return;
    const last = runs.at(-1);
    if (last && last[1] === i - 1) last[1] = i;
    else runs.push([i, i]);
  });
  return runs;
}

export function hours(start: number, end: number): number[] {
  const grid = [];
  for (let t = Math.floor(start / HOUR) * HOUR; t < end; t += HOUR) grid.push(t);
  return grid;
}

/** Round axis limits and ticks around the values. */
export function scale(values: number[], zero = false): { min: number; max: number; ticks: number[] } {
  let low = Math.min(...values, ...(zero ? [0] : []));
  let high = Math.max(...values, ...(zero ? [0] : []));
  if (!Number.isFinite(low)) [low, high] = [0, 1];
  if (low === high) [low, high] = [low - 1, high + 1];
  const rough = (high - low) / 4;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = ([1, 2, 2.5, 5, 10].find((m) => m * power >= rough) ?? 10) * power;
  const min = Math.floor(low / step) * step;
  const max = Math.ceil(high / step) * step;
  const ticks = [];
  for (let i = 0; min + i * step <= max + step / 1e6; i++) ticks.push(Number((min + i * step).toPrecision(12)));
  return { min, max, ticks };
}

export function present(values: (number | null)[]): number[] {
  return values.filter((v): v is number => v !== null);
}

const LEFT = 44;
const RIGHT = 14;
const TOP = 10;

export function Chart({ label, unit, times, series, gaps, rail, exclusive, domain, height = 260, notes, table }: ChartProps) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(800);
  const [active, setActive] = useState<number | null>(null);
  const format = useTime();
  const hint = useId();
  useEffect(() => {
    if (!box.current || typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(([entry]) => setWidth(Math.max(240, entry.contentRect.width)));
    observer.observe(box.current);
    return () => observer.disconnect();
  }, []);

  const count = times.length;
  const main = series.filter((s) => s.kind !== "dots").flatMap((s) => present(s.values));
  const axis = scale(domain ?? (main.length ? main : series.flatMap((s) => present(s.values))), unit === "µg/m³");
  const railHeight = rail ? 22 : 0;
  const bottom = height - 24 - railHeight;
  const slot = (width - LEFT - RIGHT) / Math.max(1, count);
  const x = (i: number) => LEFT + (i + 0.5) * slot;
  const y = (v: number) => TOP + (1 - (v - axis.min) / (axis.max - axis.min)) * (bottom - TOP);

  // Label midnights when there are several, otherwise round hours.
  const days = times.map((t, i) => [t, i]).filter(([t]) => format(t, "hour") === "00:00");
  const daily = days.length > 2;
  const candidates = daily ? days : times.map((t, i) => [t, i]).filter(([t]) => Number(format(t, "hour").slice(0, 2)) % 3 === 0);
  const room = Math.max(1, Math.floor((width - LEFT - RIGHT) / 64));
  const every = Math.ceil(candidates.length / room);
  const ticks = candidates.filter((_, n) => n % every === 0);

  const owner = exclusive ? times.map((_, i) => series.find((s) => s.values[i] !== null)) : [];

  const shown = active !== null && active < count ? active : null;

  function onKey(event: KeyboardEvent) {
    const from = shown ?? count;
    const moves: Record<string, number | null> = {
      ArrowLeft: Math.max(0, from - 1),
      ArrowRight: Math.min(count - 1, shown === null ? 0 : from + 1),
      Home: 0,
      End: count - 1,
      Escape: null,
    };
    if (!(event.key in moves) || !count) return;
    event.preventDefault();
    setActive(moves[event.key]);
  }

  const lines = shown === null ? [] : [...(rail?.[shown] ? [rail[shown].label] : []), ...(notes?.(shown) ?? [])];
  return (
    <div className="chart">
      {series.length > 1 && (
        <ul className="legend">
          {series.map((s) => (
            <li key={s.id}>
              <svg width="18" height="10" aria-hidden="true">
                {s.kind === "dots" ? (
                  <circle cx="9" cy="5" r="4" fill={s.color} />
                ) : (
                  <line x1="1" x2="17" y1="5" y2="5" stroke={s.color} strokeWidth="2" />
                )}
              </svg>
              {s.label}
            </li>
          ))}
        </ul>
      )}
      <div
        ref={box}
        className="plot"
        role="group"
        aria-roledescription="interactive chart"
        aria-label={label}
        aria-describedby={hint}
        tabIndex={0}
        onKeyDown={onKey}
        onBlur={() => setActive(null)}
        onPointerLeave={() => setActive(null)}
        onPointerMove={(event) => {
          const left = event.currentTarget.getBoundingClientRect().left;
          const index = Math.floor((event.clientX - left - LEFT) / slot);
          setActive(index >= 0 && index < count ? index : null);
        }}
      >
        <span id={hint} className="visually-hidden">
          Use the left and right arrow keys to read each hour. The same data is in the table below.
        </span>
        <svg width={width} height={height} aria-hidden="true">
          {gaps && segments(gaps.map((g) => (g ? 1 : null))).map(([a, b]) => (
            <rect key={a} x={LEFT + a * slot} width={(b - a + 1) * slot} y={TOP} height={bottom - TOP} className="gap" />
          ))}
          {axis.ticks.map((tick) => (
            <g key={tick}>
              <line x1={LEFT} x2={width - RIGHT} y1={y(tick)} y2={y(tick)} className={tick === axis.min ? "axis" : "grid"} />
              <text x={LEFT - 8} y={y(tick)} dy="0.32em" textAnchor="end">{number(tick, 2)}</text>
            </g>
          ))}
          {ticks.map(([t, i]) => (
            <text key={t} x={x(i)} y={bottom + railHeight + 16} textAnchor="middle">{format(t, daily ? "day" : "hour")}</text>
          ))}
          {shown !== null && <line x1={x(shown)} x2={x(shown)} y1={TOP} y2={bottom + railHeight} className="crosshair" />}
          {owner.map((s, i) => {
            const before = owner[i - 1];
            // The joining piece has the color of the hour it leads to.
            return s && before && s !== before ? (
              <line key={i} className="joint" x1={x(i - 1)} y1={y(before.values[i - 1]!)} x2={x(i)} y2={y(s.values[i]!)}
                stroke={s.color} strokeWidth="2" strokeLinecap="round" />
            ) : null;
          })}
          {series.map((s) => (
            <g key={s.id} opacity={s.kind === "reference" ? 0.5 : undefined}>
              {s.kind !== "dots" && segments(s.values).map(([a, b]) => a === b ? (
                // A lone hour between two gaps is a dot, not a line.
                <circle key={a} cx={x(a)} cy={y(s.values[a]!)} r={s.kind === "reference" ? 2 : 3} fill={s.color} />
              ) : (
                <polyline
                  key={a}
                  className="segment"
                  fill="none"
                  stroke={s.color}
                  strokeWidth={s.kind === "reference" ? 1 : 2}
                  strokeLinejoin="round"
                  strokeLinecap="round"
                  points={s.values.slice(a, b + 1).map((v, n) => `${x(a + n)},${y(v!)}`).join(" ")}
                />
              ))}
              {s.values.map((v, i) => {
                if (v === null) return null;
                if (s.kind === "dots") {
                  // An extreme raw value sits on the edge; its number is in the tooltip and table.
                  const clipped = v > axis.max || v < axis.min;
                  const at = y(Math.min(axis.max, Math.max(axis.min, v)));
                  return clipped ? (
                    <path key={i} className="ring" fill={s.color}
                      d={v > axis.max ? `M${x(i) - 5} ${at + 8}h10l-5 -8z` : `M${x(i) - 5} ${at - 8}h10l-5 8z`} />
                  ) : <circle key={i} className="ring" cx={x(i)} cy={at} r={4} fill={s.color} />;
                }
                return s.hollow?.[i] ? (
                  <circle key={i} cx={x(i)} cy={y(v)} r={3.5} fill="var(--surface)" stroke={s.color} strokeWidth="1.5" />
                ) : null;
              })}
              {shown !== null && s.values[shown] != null && s.kind !== "dots" && (
                <circle className="ring" cx={x(shown)} cy={y(s.values[shown]!)} r={5} fill={s.color} />
              )}
            </g>
          ))}
          {rail?.map((mark, i) => mark && (
            <text key={i} x={x(i)} y={bottom + 15} textAnchor="middle" className="mark">{mark.glyph}</text>
          ))}
        </svg>
        <div
          className="tooltip"
          aria-live="polite"
          hidden={shown === null}
          style={shown === null ? undefined : x(shown) < width / 2 ? { left: x(shown) + 12 } : { right: width - x(shown) + 12 }}
        >
          {shown !== null && (
            <>
              <div className="when">{format(times[shown])}</div>
              {exclusive && series.every((s) => s.values[shown] === null) && <div className="reading"><strong>No value</strong></div>}
              {series.filter((s) => !exclusive || s.values[shown] !== null).map((s) => (
                <div key={s.id} className="reading">
                  <span className="key" style={{ background: s.color }} aria-hidden="true" />
                  <strong>{s.values[shown] === null ? "No value" : `${number(s.values[shown], 2)} ${unit ?? ""}`}</strong>
                  <span>{s.label}</span>
                </div>
              ))}
              {lines.map((line) => <div key={line} className="note">{line}</div>)}
            </>
          )}
        </div>
      </div>
      {table && (
        <details>
          <summary>View as table</summary>
          <Table {...table} caption={label} />
        </details>
      )}
    </div>
  );
}

export function Table({ head, rows, caption }: { head: string[]; rows: ReactNode[][]; caption: string }) {
  return (
    // Scrollable regions need a tab stop so that they can be scrolled by keyboard.
    <div className="scroll" tabIndex={0} role="region" aria-label={`${caption}, table`}>
      <table>
        <caption className="visually-hidden">{caption}</caption>
        <thead>
          <tr>{head.map((h) => <th key={h} scope="col">{h}</th>)}</tr>
        </thead>
        <tbody>
          {rows.map((row, i) => <tr key={i}>{row.map((cell, j) => <td key={j}>{cell}</td>)}</tr>)}
        </tbody>
      </table>
    </div>
  );
}
