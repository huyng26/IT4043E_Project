import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
// Real API responses, checked against the Python contract tests.
import examples from "../../tests/fixtures/api/examples.json";
import { App } from "./App";

const NOW = Date.parse("2026-03-01T12:20:00Z");
const NORMAL = 30;
let routes: Record<string, unknown>;

const row = (hour: string, value: number | null, more = {}) => ({
  ...examples.history.response.data[0], key: hour, hour_start: hour, value_ug_m3: value, usable: value !== null, ...more,
});
const point = (hour: number, state: string, noisy: number | null, more = {}) => ({
  time: `2026-01-01T0${hour}:00:00Z`, normal: NORMAL, noisy_raw: NORMAL, noisy_raw_text: NORMAL, noisy_raw_unit: "ug/m3",
  noisy, state, flags: [], repairs: [], ...more,
});
const comparison = {
  ...examples.comparisons.response.data[0], snapshot_id: "s".repeat(64), seed: 1, injector_version: "i",
  corruption: { input_records: 4, selected_fraction: 0.3, selected_records: 2, effective_fraction: 0.25 },
  natural_defects: { pm25: { records: 4, quarantined: 0, flagged: 1 } }, series_reason: null,
  evaluation: {
    evaluation_version: "evaluation-v2", checks: { corrections_not_revived: true }, faults: [], control_false_positives: {},
    corrections: null, coverage: {}, aggregate_error: {},
    repair_accuracy: { value: null, numerator: 0, denominator: 0, reason: "no repairs were injected" },
  },
  series: [{
    domain: "pm25", entity_id: "openaq:1", source_id: "a", variable: "pm25", unit: "µg/m³",
    points: [
      point(0, "unchanged", NORMAL), point(1, "repaired", NORMAL, { noisy_raw: null, noisy_raw_text: " 30 ", repairs: ["numeric_string_parsed"] }),
      point(2, "corrected", null), point(3, "omitted", null, { noisy_raw: null, noisy_raw_text: null }),
    ],
  }],
  examples: [{
    fault: "numeric_string", domain: "pm25", variable: "pm25", entity_id: "openaq:1", time: "2026-01-01T01:00:00Z", reference_value: NORMAL,
    received_value: " 30 ", received_unit: "ug/m3", received_readable: true, processed_value: NORMAL, disposition: "accepted",
    reason: null, flags: [], repairs: ["numeric_string_parsed"],
  }],
};

beforeEach(() => {
  vi.useFakeTimers({ now: NOW, toFake: ["Date"] });
  routes = {
    "/api/v1/stations": { ...examples.stations.response, page: { limit: 1000, next_cursor: null } },
    "/latest": examples.latest.response,
    "/history": { ...examples.history.response, page: { limit: 1000, next_cursor: null }, data: [
      row("2026-03-01T05:00:00Z", 20),
      row("2026-03-01T06:00:00Z", null, { status: "recomputing", reason: "correction" }),
      row("2026-03-01T07:00:00Z", 22, { execution: "speed" }),
      // 08:00 never arrived.
      row("2026-03-01T09:00:00Z", 142, { warnings: ["spike"] }),
    ] },
    "/api/v1/weather": { ...examples.weather.response, page: { limit: 1, next_cursor: null } },
    "/api/v1/quality/summary": examples["quality-summary"].response,
    "/api/v1/quality/records": examples["quality-records"].response,
    "/api/v1/comparisons": examples.comparisons.response,
    "/api/v1/forecasts": examples.forecasts.response,
    "/api/v1/demo": { phase: 0, phases: 3, title: "Provisional value", detail: "Detail" },
  };
  vi.stubGlobal("fetch", async (target: string) => {
    const path = target.split("?")[0];
    const body = path.startsWith("/api/v1/comparisons/") ? { meta: examples.comparisons.response.meta, data: comparison }
      : routes[path] ?? routes[path.slice(path.lastIndexOf("/"))];
    if (body instanceof Response) return body.clone();
    if (path.startsWith("/api/v1/cities/")) {
      const reply = body as { data: object[] };
      const rows = reply.data.map((r) => ({ source: "openaq", source_station_id: examples.stations.response.data[0].station_id, ...r }));
      return Response.json({ meta: examples.history.response.meta, data: { location_id: "x", members: [], source_hours: {}, rows } });
    }
    return new Response(JSON.stringify(body ?? { error: { code: "not_found", message: `no ${path}` } }), { status: body ? 200 : 404 });
  });
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

const open = (view: string) => {
  location.hash = `#/${view}`;
  return render(<App />);
};
const failure = (message: string) => new Response(JSON.stringify({ error: { code: "unavailable", message } }), { status: 503 });

describe("monitoring", () => {
  it("uses the selected marker for readings and replaces pins when the data scope changes", async () => {
    const [base] = examples.stations.response.data;
    const north = { ...base, station_id: "live:north", name: "Live North", country_code: "VN", latitude: 21, longitude: 105 };
    const south = {
      ...base, station_id: "live:south", name: "Live South", country_code: "TH", latitude: 13.75, longitude: 100.5,
      latest_pm25_ug_m3: 0, latest_pm25_at: "2026-03-01T08:00:00Z", // the same hour as /latest below
    };
    const runStation = { ...base, station_id: "run:central", name: "Run Central", latitude: 16, longitude: 108 };
    const comparison = examples.comparisons.response.data[0];
    const runId = comparison.runs!.noisy.run_id;
    const requested: string[] = [];
    const original = fetch;
    routes["/latest"] = {
      ...examples.latest.response,
      data: {
        latest_observation: row("2026-03-01T07:00:00Z", 0),
        latest_usable: row("2026-03-01T07:00:00Z", 0),
      },
    };

    vi.stubGlobal("fetch", async (target: string, init: RequestInit) => {
      requested.push(target);
      const address = new URL(target, "https://test.example");
      if (address.pathname === "/api/v1/stations") {
        const active = address.searchParams.get("scope") === "experiment";
        return Response.json({
          ...examples.stations.response,
          page: { limit: 1000, next_cursor: null },
          data: active ? [runStation] : [north, south],
        });
      }
      return original(target, init);
    });

    open("monitoring");
    const user = userEvent.setup();
    const map = within(await screen.findByRole("region", { name: "Station map" }));
    const nation = screen.getByRole<HTMLSelectElement>("combobox", { name: "Nation" });
    await user.selectOptions(nation, "VN");
    fireEvent.click(await map.findByRole("button", { name: "Live South" }));
    expect(nation.value).toBe("");
    expect(screen.getByRole<HTMLInputElement>("combobox", { name: "Station" }).value).toContain("Live South");
    const selected = within(map.getByRole("group", { name: "Selected station" }));
    expect(await selected.findByText("0")).toBeTruthy();
    expect(requested.some((path) => path.includes("live%3Asouth/latest?scope=live"))).toBe(true);

    await user.selectOptions(screen.getByRole("combobox", { name: "Data" }), runId);
    expect(await screen.findByRole("button", { name: "Run Central" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Live North" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Live South" })).toBeNull();
    expect(requested.some((path) => path.includes("run%3Acentral/latest?scope=experiment&run_id="))).toBe(true);
  });

  it("shows gaps, recomputing, provisional and warnings", async () => {
    open("monitoring");
    const card = await screen.findByRole("region", { name: "Hourly PM2.5" });
    expect(card.querySelectorAll(".segment")).toHaveLength(0); // no two usable hours touch
    const rows = [...card.querySelectorAll("tbody tr")].map((tr) => tr.textContent);
    expect(rows.find((r) => r?.includes("06:00"))).toContain("Recomputing");
    expect(rows.find((r) => r?.includes("07:00"))).toContain("provisional");
    expect(rows.find((r) => r?.includes("08:00"))).toContain("No observation arrived");
    expect(rows.find((r) => r?.includes("09:00"))).toContain("142");
    expect(rows.find((r) => r?.includes("09:00"))).toContain("spike");
    expect(within(card).getAllByText(/rules-v2/).length).toBeGreaterThan(0);
  });

  it("marks hourly scan values and says when a station's history ends", async () => {
    const reply = examples.history.response;
    routes["/history"] = { ...reply, page: { limit: 1000, next_cursor: null }, data: [
      row("2026-03-01T07:00:00Z", 22, { execution: "scan", rule_version: null }),
    ] };
    const { unmount } = open("monitoring");
    const card = await screen.findByRole("region", { name: "Hourly PM2.5" });
    expect(card.querySelector("tbody")?.textContent).toContain("Hourly scan, not quality-checked");
    unmount();

    routes["/history"] = { ...reply, page: { limit: 1000, next_cursor: null }, data: [] };
    const old = row("2026-02-20T07:00:00Z", 22);
    routes["/latest"] = { ...examples.latest.response, data: { latest_observation: old, latest_usable: old } };
    open("monitoring");
    expect(await screen.findByText(/The last hourly value of this station is from 20 Feb/)).toBeTruthy();
  });

  it("combines the sources of a live city point and names each one", async () => {
    const [base] = examples.stations.response.data;
    routes["/api/v1/stations"] = {
      ...examples.stations.response, page: { limit: 1000, next_cursor: null },
      data: [{ ...base, station_id: "openaq:1", weather_location_id: "open-meteo:x" }],
    };
    routes["/history"] = { data: [
      row("2026-03-01T05:00:00Z", 20, { source: "openaq", source_station_id: "openaq:1" }),
      row("2026-03-01T06:00:00Z", 21, { source: "openaq", source_station_id: "openaq:2" }),
      row("2026-03-01T07:00:00Z", 9, { source: "waqi", source_station_id: "waqi:3" }),
      row("2026-03-01T08:00:00Z", 5, { source: "open-meteo-aq", source_station_id: "open-meteo-aq:x" }),
      row("2026-03-01T09:00:00Z", 6, { source: "open-meteo-aq", source_station_id: "open-meteo-aq:x" }),
      // 10:00 has no value from any source.
      row("2026-03-01T11:00:00Z", 8, { source: "waqi", source_station_id: "waqi:3" }),
    ] };
    const requested: string[] = [];
    const original = fetch;
    vi.stubGlobal("fetch", (target: string, init: RequestInit) => { requested.push(target); return original(target, init); });
    open("monitoring");
    const card = await screen.findByRole("region", { name: "Hourly PM2.5" });
    expect(requested.some((path) => path.startsWith("/api/v1/cities/open-meteo%3Ax/history?scope=live"))).toBe(true);
    const rows = [...card.querySelectorAll("tbody tr")].map((tr) => tr.textContent);
    const at = (hour: string) => rows.find((r) => r?.includes(hour));
    expect(at("05:00")).toContain("OpenAQ (measured)");
    expect(at("05:00")).not.toContain("nearby");
    expect(at("06:00")).toContain("nearby station openaq:2");
    expect(at("07:00")).toContain("WAQI (measured)");
    expect(at("08:00")).toContain("Open-Meteo (model estimate)");
    // Colored pieces joined where the source changes, but not across the empty 10:00.
    const colors = (kind: string) => [...card.querySelectorAll(kind)].map((line) => line.getAttribute("stroke"));
    expect(colors(".segment")).toEqual(["var(--series-1)", "var(--series-2)"]);
    expect(colors(".joint")).toEqual(["var(--series-3)", "var(--series-2)"]);
  });

  it("keeps an experiment run on the station's own series", async () => {
    const runId = examples.comparisons.response.data[0].runs!.noisy.run_id;
    const requested: string[] = [];
    const original = fetch;
    vi.stubGlobal("fetch", (target: string, init: RequestInit) => { requested.push(target); return original(target, init); });
    open("monitoring");
    await screen.findByRole("region", { name: "Hourly PM2.5" });
    requested.length = 0;
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Data" }), runId);
    await screen.findByRole("region", { name: "Hourly PM2.5" });
    const asked = requested.filter((path) => path.includes("/history?"));
    expect(asked.length).toBeGreaterThan(0);
    expect(asked.every((path) => path.startsWith("/api/v1/stations/"))).toBe(true);
  });

  it("hides United States stations until asked", async () => {
    const [base] = examples.stations.response.data;
    routes["/api/v1/stations"] = {
      ...examples.stations.response, page: { limit: 1000, next_cursor: null },
      data: [
        { ...base, station_id: "a:us", name: "Casper", country_code: "US", latitude: 42.8, longitude: -106.3, weather_location_id: null },
        { ...base, station_id: "b:th", name: "Bangkok", country_code: "TH", latitude: 13.7, longitude: 100.5, weather_location_id: null },
      ],
    };
    open("monitoring");
    await screen.findByRole("button", { name: "Bangkok" });
    expect(screen.queryByRole("button", { name: "Casper" })).toBeNull();
    expect(screen.getByRole("option", { name: "All nations (1)" })).toBeTruthy();
    expect(screen.getByRole<HTMLInputElement>("combobox", { name: "Station" }).value).toContain("Bangkok");
    fireEvent.click(screen.getByRole("checkbox", { name: "Show United States (1)" }));
    expect(await screen.findByRole("button", { name: "Casper" })).toBeTruthy();
    expect(screen.getByRole("option", { name: "All nations (2)" })).toBeTruthy();
  });

  it("labels demo data", async () => {
    open("monitoring");
    expect(await screen.findByText(/synthetic data, not real measurements/)).toBeTruthy();
  });

  it("shows an error without hiding the rest of the page", async () => {
    routes["/latest"] = failure("the serving layer is unavailable");
    open("monitoring");
    expect((await screen.findByRole("alert")).textContent).toContain("the serving layer is unavailable");
    expect(screen.getByRole("combobox", { name: "Station" })).toBeTruthy();
  });

  it("shows an empty period", async () => {
    routes["/history"] = { ...examples.history.response, data: [], page: null, meta: { ...examples.history.response.meta, status: "empty" } };
    open("monitoring");
    expect(await screen.findByText("No observations in this period")).toBeTruthy();
  });

  it("maps stations with city and nation and filters via searchable combobox", async () => {
    open("monitoring");
    const box = await screen.findByRole("combobox", { name: "Station" });
    expect((box as HTMLInputElement).value).toContain("Demo, Vietnam (VN)");
    await userEvent.click(box);
    await userEvent.type(box, "Riverside");
    const listbox = screen.getByRole("listbox", { name: "Matching stations" });
    const options = within(listbox).getAllByRole("option");
    expect(options).toHaveLength(1);
    expect(options[0].textContent).toContain("Demo Riverside");
    expect(options[0].textContent).toContain("Demo, Vietnam (VN)");
    await userEvent.click(options[0]);
    expect((box as HTMLInputElement).value).toContain("Demo Riverside · Demo, Vietnam (VN)");
  });

  it("clears a station search and returns focus using the keyboard", async () => {
    const user = userEvent.setup();
    open("monitoring");
    const box = await screen.findByRole<HTMLInputElement>("combobox", { name: "Station" });
    await user.type(box, "Riverside");
    const clear = screen.getByRole("button", { name: "Clear search" });
    await user.tab();
    expect(document.activeElement).toBe(clear);
    await user.keyboard("{Enter}");
    expect(document.activeElement).toBe(box);
    expect(box.value).toBe("");
    expect(within(screen.getByRole("listbox")).getAllByRole("option")).toHaveLength(examples.stations.response.data.length);
    await user.tab();
    expect(box.getAttribute("aria-expanded")).toBe("false");
    expect(box.value).toContain("Demo Central");
  });

  it("includes stations and nation counts from later catalog pages", async () => {
    const first = examples.stations.response;
    const station = first.data[0];
    routes["/api/v1/stations"] = {
      ...first,
      data: Array.from({ length: 1000 }, (_, index) => ({ ...station, station_id: `openaq:${index}` })),
      page: { limit: 1000, next_cursor: "page+2" },
    };
    const originalFetch = fetch;
    vi.stubGlobal("fetch", (target: string, init: RequestInit) => {
      const requested = new URL(target, "http://localhost");
      if (requested.pathname === "/api/v1/stations" && requested.searchParams.get("cursor") === "page+2") {
        return Promise.resolve(new Response(JSON.stringify({
          ...first,
          data: [{ ...station, station_id: "openaq:1000", name: "Kyoto Central", locality: "Kyoto", country_code: "JP", latitude: 35.01, longitude: 135.77 }],
          page: { limit: 1000, next_cursor: null },
        })));
      }
      return originalFetch(target, init);
    });
    open("monitoring");
    await screen.findByRole("option", { name: "All nations (1001)" });
    const map = within(await screen.findByRole("region", { name: "Station map" }));
    await userEvent.type(map.getByRole("searchbox", { name: "Search the map" }), "Kyoto Central");
    expect(await map.findByRole("button", { name: "Kyoto Central" })).toBeTruthy();
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Nation" }), "JP");
    const box = screen.getByRole<HTMLInputElement>("combobox", { name: "Station" });
    expect(box.value).toContain("Kyoto Central");
  });
});

describe("comparison", () => {
  it("keeps normal, received and cleaned values apart", async () => {
    open("comparison");
    const card = await screen.findByRole("region", { name: "Noisy run" });
    const rows = [...card.querySelectorAll("tbody tr")].map((tr) => [...tr.querySelectorAll("td")].map((td) => td.textContent));
    expect(rows[1].slice(1)).toEqual(["30", '" 30 " ug/m3', "30", "Repaired, Number sent as text"]);
    expect(rows[2].slice(1)).toEqual(["30", "30 ug/m3", "–", "Corrected to null"]);
    expect(rows[3].slice(1)).toEqual(["30", "Nothing", "–", "Never arrived"]);
  });

  it("says when a metric could not be assessed", async () => {
    open("comparison");
    expect(await screen.findByText("no repairs were injected")).toBeTruthy();
  });
});

describe("quality", () => {
  it("drills down from a count to its examples", async () => {
    const asked: string[] = [];
    const inner = fetch;
    vi.stubGlobal("fetch", (target: string, init: RequestInit) => {
      asked.push(target);
      return inner(target, init);
    });
    open("quality");
    const card = await screen.findByRole("region", { name: "PM2.5" });
    await userEvent.click(within(card).getByRole("button", { name: "Unreadable payload" }));
    expect(asked.at(-1)).toContain("domain=pm25&kind=quarantine&reason=invalid_json");
  });
});

describe("forecast", () => {
  it("lists only nations and stations that have a forecast", async () => {
    const [base] = examples.stations.response.data;
    const place = (id: string, name: string, country_code: string, point: string) => ({
      ...base, station_id: id, source: "openaq", name, country_code, weather_location_id: `open-meteo:${point}`,
    });
    routes["/api/v1/stations"] = { ...examples.stations.response, page: { limit: 1000, next_cursor: null }, data: [
      place("openaq:1", "Hanoi", "VN", "a"), place("openaq:2", "Berlin", "DE", "b"), place("openaq:3", "Boston", "US", "c"),
    ] };
    routes["/api/v1/forecasts/stations"] = { ...examples.forecasts.response, data: ["open-meteo-aq:a"] };
    open("forecast");
    const nations = within(await screen.findByLabelText("Nation"));
    await waitFor(() => expect(nations.getAllByRole("option").map((o) => o.textContent))
      .toEqual(["All nations (1)", "Vietnam (VN) · 1"]));
    expect(screen.queryByRole("checkbox", { name: /Show United States/ })).toBeNull();
  });

  it("explains why there is none and invents nothing", async () => {
    open("forecast");
    expect(await screen.findByText(/No forecast model is available yet/)).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
  });
});
