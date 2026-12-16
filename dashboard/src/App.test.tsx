import { fireEvent, render, screen, within } from "@testing-library/react";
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
    "/api/v1/stations": examples.stations.response,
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
    const north = { ...base, station_id: "live:north", name: "Live North", latitude: 21, longitude: 105 };
    const south = { ...base, station_id: "live:south", name: "Live South", latitude: 11, longitude: 107 };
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
        return Response.json({ ...examples.stations.response, data: active ? [runStation] : [north, south] });
      }
      return original(target, init);
    });

    open("monitoring");
    const user = userEvent.setup();
    const map = within(await screen.findByRole("region", { name: "Station map" }));
    fireEvent.click(await map.findByRole("button", { name: "Live South" }));
    expect((screen.getByRole("combobox", { name: "Station" }) as HTMLSelectElement).value).toBe("live:south");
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
  it("explains why there is none and invents nothing", async () => {
    open("forecast");
    expect(await screen.findByText(/No forecast model is available yet/)).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
  });
});
