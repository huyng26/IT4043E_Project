import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import examples from "../../../tests/fixtures/api/examples.json";
import { HOUR } from "../format";
import type { Forecast as Row, Meta } from "../types";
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
