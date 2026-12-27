import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import examples from "../../../tests/fixtures/api/examples.json";
import { HOUR } from "../format";
import type { Forecast as Row, ForecastHorizonMetrics, Meta } from "../types";
import { Forecast } from "./Forecast";

const origin = "2026-03-01T12:00:00Z";
const props = {
  scope: "live" as const, runId: null, days: 3, refresh: 0, station: examples.stations.response.data[0],
};
const forecasts = "/api/v1/forecasts";
const metrics = "/api/v1/models/model-1/metrics";
let routes: Record<string, unknown>;

function prediction(horizon: number, fields: Partial<Row> = {}): Row {
  return {
    station_id: props.station.station_id, origin, horizon_hours: horizon,
    valid_time: new Date(Date.parse(origin) + horizon * HOUR).toISOString(),
    prediction_ug_m3: 15, model_id: "model-1", input_cutoff: origin, status: "ready", ...fields,
  };
}

function reply<T>(data: T, meta: Partial<Meta> = {}) {
  return { data, meta: { ...examples.forecasts.response.meta, status: "ready", reason: null, ...meta } };
}

function scoring(horizon: number, fields: Partial<ForecastHorizonMetrics> = {}): ForecastHorizonMetrics {
  return {
    horizon_hours: horizon, common_n: 24, model_common_mae: 3.25, model_common_rmse: 4.1,
    persistence_n: 24, persistence_mae: 5.4, persistence_rmse: 6.75, ...fields,
  };
}

beforeEach(() => {
  routes = {
    [forecasts]: reply([prediction(1, { prediction_ug_m3: 0 }),
      prediction(2, { prediction_ug_m3: null, status: "unavailable" }),
      prediction(3, { prediction_ug_m3: 19.5, status: "stale" })]),
    [metrics]: reply(null, { status: "unavailable", reason: "No model metrics were saved" }),
  };
  vi.stubGlobal("fetch", vi.fn(async (target: string) => {
    const body = routes[target.split("?")[0]];
    if (body instanceof Response) return body.clone();
    return Response.json(body ?? { error: { message: "Missing test route" } }, { status: body ? 200 : 404 });
  }));
});
afterEach(() => vi.unstubAllGlobals());

describe("forecast predictions", () => {
  it("shows the valid-time trend and preserves zero, stale and missing predictions", async () => {
    render(<Forecast {...props} />);
    const chart = await screen.findByRole("group", { name: "24-hour PM2.5 forecast" });
    const table = within(screen.getByRole("table", { name: "Forecast predictions" }));
    expect(table.getByText("0")).toBeTruthy();
    expect(table.getByText("Unavailable")).toBeTruthy();
    expect(table.getByText("Stale")).toBeTruthy();
    expect(table.getAllByRole("row")).toHaveLength(25); // Header and all 24 horizons.
    expect(table.getAllByText("Not published")).toHaveLength(21);
    expect(screen.getByText("Input data cutoff").parentElement?.textContent).toContain("12:00 UTC");
    expect(chart.querySelectorAll(".segment")).toHaveLength(0);
    expect(chart.querySelectorAll("rect.gap")).toHaveLength(2);

    const user = userEvent.setup();
    chart.focus();
    await user.keyboard("{Home}");
    expect(within(chart).getByText("0 µg/m³")).toBeTruthy();
    await user.keyboard("{ArrowRight}");
    expect(within(chart).getByText("Prediction unavailable.")).toBeTruthy();
    await user.keyboard("{ArrowRight}");
    expect(within(chart).getByText("Input data is degraded.")).toBeTruthy();
    await user.keyboard("{End}");
    expect(within(chart).getByText("24 h ahead")).toBeTruthy();
    expect(within(chart).getByText("No prediction was published.")).toBeTruthy();
  });

  it("falls back to the labelled modelled forecast of the same city point", async () => {
    const station = { ...props.station, station_id: "openaq:7", weather_location_id: "open-meteo:abc" };
    const calls: string[] = [];
    vi.stubGlobal("fetch", vi.fn(async (target: string) => {
      calls.push(target);
      if (!target.startsWith(forecasts)) return Response.json(routes[metrics]);
      const id = new URL(target, "http://x").searchParams.get("station_id");
      return Response.json(reply(id === "open-meteo-aq:abc" ? [prediction(1)] : []));
    }));
    render(<Forecast {...props} station={station} />);
    expect(await screen.findByText(/modelled PM2.5 in this area/)).toBeTruthy();
    expect(screen.getByRole("table", { name: "Forecast predictions" })).toBeTruthy();
    expect(calls.filter((target) => target.startsWith(forecasts))).toHaveLength(2);
  });

  it("keeps the station's own forecast without a fallback request", async () => {
    render(<Forecast {...props} station={{ ...props.station, weather_location_id: "open-meteo:abc" }} />);
    await screen.findByRole("table", { name: "Forecast predictions" });
    expect(screen.queryByText(/modelled PM2.5 in this area/)).toBeNull();
    expect(vi.mocked(fetch).mock.calls.filter(([target]) => String(target).startsWith(forecasts))).toHaveLength(1);
  });

  it("reports no forecast when neither series has one", async () => {
    routes[forecasts] = reply([], { status: "unavailable", reason: "Nothing here" });
    render(<Forecast {...props} station={{ ...props.station, weather_location_id: "open-meteo:abc" }} />);
    expect(await screen.findByText("Nothing here")).toBeTruthy();
  });

  it("identifies a served persistence baseline and loads the trained model's metrics", async () => {
    routes[forecasts] = reply([prediction(1, { model_id: "persistence:model-1" })]);
    routes["/api/v1/models/persistence%3Amodel-1/metrics"] = routes[metrics];

    render(<Forecast {...props} />);
    expect(await screen.findByText("Persistence baseline")).toBeTruthy();
    expect(await screen.findByText("No model metrics were saved")).toBeTruthy();
    expect(vi.mocked(fetch).mock.calls.map(([target]) => target)).toContain("/api/v1/models/persistence%3Amodel-1/metrics");
  });

  it("keeps row states visible when every published prediction is unavailable", async () => {
    routes[forecasts] = reply([prediction(1, { prediction_ug_m3: null, input_cutoff: null, status: "unavailable" })]);
    render(<Forecast {...props} />);
    expect(await screen.findByText("No usable predictions")).toBeTruthy();
    expect(screen.getByText("Unknown")).toBeTruthy();
    expect(within(screen.getByRole("table", { name: "Forecast predictions" })).getByText("Unavailable")).toBeTruthy();
    expect(screen.queryByRole("group", { name: "24-hour PM2.5 forecast" })).toBeNull();
  });
});

describe("forecast model performance", () => {
  it("shows held-out errors and compares only rows with identical sample cohorts", async () => {
    routes[metrics] = reply({
      model_id: "model-1",
      split: "test",
      horizons: [
        scoring(2, { common_n: 12, persistence_n: 18 }),
        scoring(1),
        scoring(3, { common_n: 0, model_common_mae: null, model_common_rmse: null }),
      ],
    });

    render(<Forecast {...props} />);
    const table = within(await screen.findByRole("table", { name: "Forecast errors by horizon" }));
    const [, first, second, third] = table.getAllByRole("row");
    const cells = (row: HTMLElement) => within(row).getAllByRole("cell").map((cell) => cell.textContent);
    expect(cells(first)).toEqual(["1", "24", "3.25", "4.1", "24", "5.4", "6.75"]);
    expect(cells(second)).toEqual(["2", "12", "3.25", "4.1", "18", "5.4", "6.75"]);
    expect(cells(third)).toEqual(["3", "0", "–", "–", "24", "5.4", "6.75"]);
    expect(first.querySelectorAll(".mae-track")).toHaveLength(2);
    expect(second.querySelectorAll(".mae-track")).toHaveLength(0);
    expect(screen.getByText(/Held-out test results across stations/)).toBeTruthy();
  });

  it("leaves forecasts available when the metrics request fails", async () => {
    routes[metrics] = Response.json({ error: { message: "Metrics store unavailable" } }, { status: 503 });
    render(<Forecast {...props} />);

    expect(await screen.findByRole("table", { name: "Forecast predictions" })).toBeTruthy();
    const panel = screen.getByRole("region", { name: "Model performance" });
    expect((await within(panel).findByRole("alert")).textContent).toContain("Metrics store unavailable");
  });

  it("drops old metrics when a refreshed forecast changes serving models", async () => {
    routes[metrics] = reply({ model_id: "model-1", split: "test", horizons: [scoring(1, { model_common_mae: 1.11 })] });
    const { rerender } = render(<Forecast {...props} />);
    const oldTable = await screen.findByRole("table", { name: "Forecast errors by horizon" });
    expect(within(oldTable).getByText("1.11")).toBeTruthy();

    routes[forecasts] = reply([prediction(1, { model_id: "model-2" })]);
    routes["/api/v1/models/model-2/metrics"] = reply({ model_id: "model-2", split: "test", horizons: [
      scoring(1, { model_common_mae: 2.22 }),
    ] });
    rerender(<Forecast {...props} refresh={1} />);
    const panel = screen.getByRole("region", { name: "Model performance" });
    expect(await within(panel).findByText("2.22")).toBeTruthy();
    expect(within(panel).queryByText("1.11")).toBeNull();
  });
});
