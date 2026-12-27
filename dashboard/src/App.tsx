import { useCallback, useEffect, useMemo, useState } from "react";
import { getAllPages, getJson, url, useApi } from "./api";
import { nationName, ZoneContext, type Zone } from "./format";
import { dedupeStations, modeledStation } from "./map/stations";
import type { ComparisonSummary, Reply, Station } from "./types";
import { Notice, Select, StationPicker } from "./ui";
import { Comparison } from "./views/Comparison";
import { Forecast } from "./views/Forecast";
import { Monitoring } from "./views/Monitoring";
import { Quality } from "./views/Quality";

const VIEWS = { monitoring: "Monitoring", comparison: "Comparison", quality: "Data quality", forecast: "Forecast" };
type View = keyof typeof VIEWS;

// United States stations outnumber all others together, so they start hidden.
const isUnitedStates = (station: Station) => station.country_code?.trim().toUpperCase() === "US";

export interface Filters {
  scope: "live" | "experiment";
  runId: string | null;
  station: Station | null;
  days: number;
  refresh: number;
}

function currentView(): View {
  const name = location.hash.replace(/^#\/?/, "");
  return name in VIEWS ? (name as View) : "monitoring";
}

/** Remember one per-viewer preference; storage may be blocked. */
function usePreference(key: string, initial: Zone): [Zone, (value: Zone) => void] {
  const [value, setValue] = useState<Zone>(() => {
    try {
      return localStorage.getItem(key) === "local" ? "local" : initial;
    } catch {
      return initial;
    }
  });
  return [value, (next) => {
    setValue(next);
    try {
      localStorage.setItem(key, next);
    } catch {
      // Not remembered; nothing else changes.
    }
  }];
}

export function App() {
  const [view, setView] = useState(currentView);
  const [zone, setZone] = usePreference("zone", "UTC");
  const [source, setSource] = useState("live");
  const [nation, setNation] = useState("");
  const [showUs, setShowUs] = useState(false);
  const [stationId, setStationId] = useState("");
  const [days, setDays] = useState(3);
  const [refresh, setRefresh] = useState(0);

  useEffect(() => {
    const onHash = () => setView(currentView());
    addEventListener("hashchange", onHash);
    const timer = setInterval(() => setRefresh((n) => n + 1), 60_000);
    return () => {
      removeEventListener("hashchange", onHash);
      clearInterval(timer);
    };
  }, []);
  useEffect(() => {
    document.title = `${VIEWS[view]} · Urban Air Quality`;
  }, [view]);

  const live = source === "live";
  const scope = live ? "live" : "experiment";
  const runId = live ? null : source;
  const comparisons = useApi<Reply<ComparisonSummary[]>>("/api/v1/comparisons", refresh);
  const stations = useApi<Reply<Station[]>>(
    url("/api/v1/stations", { scope, run_id: runId, limit: 1000 }), refresh, getAllPages<Station>,
  );
  // The Forecast tab lists only places with a forecast; without that list it shows all.
  const forecasted = useApi<Reply<string[]>>(
    view === "forecast" ? url("/api/v1/forecasts/stations", { scope, run_id: runId }) : null, refresh,
  );
  const allStations = useMemo(() => {
    const all = dedupeStations(stations.data?.data ?? []);
    const ids = new Set(forecasted.data?.data);
    if (view !== "forecast" || !ids.size) return all;
    return all.filter((s) => ids.has(s.station_id) || ids.has(modeledStation(s) ?? ""));
  }, [stations.data, forecasted.data, view]);
  const usCount = useMemo(() => allStations.filter(isUnitedStates).length, [allStations]);
  // With nothing else to show, hiding them would only leave an empty page.
  const canHideUs = usCount > 0 && usCount < allStations.length;
  const catalog = useMemo(
    () => (canHideUs && !showUs ? allStations.filter((s) => !isUnitedStates(s)) : allStations),
    [allStations, canHideUs, showUs]);
  const nationOptions = useMemo<[string, string][]>(() => {
    const counts = new Map<string, number>();
    for (const s of catalog) {
      const code = s.country_code?.trim().toUpperCase();
      if (code) counts.set(code, (counts.get(code) ?? 0) + 1);
    }
    const sorted = [...counts.entries()].sort((a, b) => nationName(a[0]).localeCompare(nationName(b[0])));
    return [
      ["", `All nations (${catalog.length})`],
      ...sorted.map(([code, count]): [string, string] => {
        const full = nationName(code);
        return [code, `${full && full !== code ? `${full} (${code})` : code} · ${count}`];
      }),
    ];
  }, [catalog]);
  const visibleCatalog = nation ? catalog.filter((s) => s.country_code?.trim().toUpperCase() === nation) : catalog;
  const activeCatalog = visibleCatalog.length ? visibleCatalog : catalog;
  const station = activeCatalog.find((s) => s.station_id === stationId) ?? activeCatalog[0] ?? null;
  const demo = stations.data?.meta.demo || comparisons.data?.meta.demo || false;

  const chooseMapStation = useCallback((id: string) => {
    const selected = catalog.find((entry) => entry.station_id === id);
    if (!selected) return;
    if (nation && selected.country_code?.trim().toUpperCase() !== nation) setNation("");
    setStationId(id);
  }, [catalog, nation]);

  const sources: [string, string][] = [["live", "Live data"]];
  for (const c of comparisons.data?.data ?? [])
    for (const mode of ["normal", "noisy"] as const)
      if (c.runs?.[mode]) sources.push([c.runs[mode].run_id, `Experiment ${c.comparison_id.slice(0, 9)}, ${mode} run`]);

  const filters: Filters = { scope, runId, station, days, refresh };
  const needsStation = view === "monitoring" || view === "forecast";
  return (
    <ZoneContext value={zone}>
      <a className="skip" href="#main" onClick={(event) => {
        event.preventDefault(); // The hash holds the current view.
        document.getElementById("main")?.focus();
      }}>Skip to content</a>
      <header className="top">
        <div className="brand">
          <svg viewBox="0 0 24 24" width="24" height="24" aria-hidden="true">
            <path d="M3 16c3 0 3-8 6-8s3 8 6 8 3-5 6-5" fill="none" stroke="var(--series-1)" strokeWidth="2.5" strokeLinecap="round" />
          </svg>
          <h1>Urban Air Quality</h1>
        </div>
        <nav aria-label="Views">
          {(Object.keys(VIEWS) as View[]).map((key) => (
            <a key={key} href={`#/${key}`} aria-current={key === view ? "page" : undefined}>{VIEWS[key]}</a>
          ))}
        </nav>
        <Select name="Times in" value={zone} onChange={(value) => setZone(value as Zone)} options={[["UTC", "UTC"], ["local", "My time zone"]]} />
      </header>
      {demo && <DemoBanner onAdvance={() => setRefresh((n) => n + 1)} />}
      <main id="main" tabIndex={-1}>
        {view !== "comparison" && (
          <form className="filters" aria-label="Filters" onSubmit={(event) => event.preventDefault()}>
            <Select name="Data" value={source} onChange={setSource} options={sources} />
            {needsStation && nationOptions.length > 1 && (
              <Select name="Nation" value={nation && nationOptions.some(([k]) => k === nation) ? nation : ""} onChange={setNation} options={nationOptions} />
            )}
            {needsStation && canHideUs && (
              <label className="check">
                <input type="checkbox" checked={showUs} onChange={(event) => setShowUs(event.target.checked)} />
                Show United States ({usCount})
              </label>
            )}
            {needsStation && activeCatalog.length > 0 && (
              <StationPicker stations={activeCatalog} value={station} onChange={setStationId} />
            )}
            {view === "monitoring" && (
              <Select name="Period" value={String(days)} onChange={(value) => setDays(Number(value))}
                options={[["1", "Last 24 hours"], ["3", "Last 3 days"], ["7", "Last 7 days"], ["30", "Last 30 days"], ["90", "Last 90 days"]]} />
            )}
            <button type="button" onClick={() => setRefresh((n) => n + 1)}>Refresh</button>
          </form>
        )}
        {view === "forecast" && forecasted.loading && !forecasted.data ? (
          <p className="loading" role="status">Loading forecasts…</p>
        ) : needsStation && !station ? (
          stations.error ? <Notice kind="error" title="Could not load stations">{stations.error.message}</Notice>
            : stations.loading ? <p className="loading" role="status">Loading stations…</p>
              : <Notice title="No station to show">{stations.data?.meta.reason ?? "The catalog is empty."}</Notice>
        ) : view === "monitoring" ? (
          <Monitoring
            {...filters}
            station={station!}
            catalog={catalog}
            nation={nation}
            onChooseStation={chooseMapStation}
          />
        )
          : view === "comparison" ? <Comparison list={comparisons} refresh={refresh} />
            : view === "quality" ? <Quality key={source} {...filters} />
              : <Forecast {...filters} station={station!} />}
      </main>
    </ZoneContext>
  );
}

interface DemoState { phase: number; phases: number; title: string; detail: string }

function DemoBanner({ onAdvance }: { onAdvance: () => void }) {
  const [turn, setTurn] = useState(0);
  const { data } = useApi<DemoState>("/api/v1/demo", turn);
  const [failed, setFailed] = useState(false);
  async function advance() {
    try {
      await getJson("/api/v1/demo/advance", undefined, "POST");
      setFailed(false);
      setTurn((n) => n + 1);
      onAdvance();
    } catch {
      setFailed(true);
    }
  }
  return (
    <aside className="demo" aria-label="Demo mode">
      <strong>Demo mode: synthetic data, not real measurements.</strong>
      {data && (
        <>
          <span aria-live="polite">Step {data.phase + 1} of {data.phases}, {data.title.toLowerCase()}: {data.detail}</span>
          <button type="button" onClick={advance}>{data.phase + 1 === data.phases ? "Start again" : "Next step"}</button>
        </>
      )}
      {failed && <span role="alert">The step could not be changed.</span>}
    </aside>
  );
}
