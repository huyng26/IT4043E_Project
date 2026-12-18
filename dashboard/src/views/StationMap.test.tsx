import { fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import examples from "../../../tests/fixtures/api/examples.json";
import { StationMap } from "./StationMap";

const central = {
  ...examples.stations.response.data[0],
  station_id: "station:central",
  name: "Đà Nẵng Central",
  country_code: "VN",
  latitude: 16.07,
  longitude: 108.22,
};
const second = { ...central, station_id: "station:partner", name: "Partner sensor station" };
const tokyo = {
  ...central,
  station_id: "station:tokyo",
  name: "Tokyo",
  country_code: "JP",
  latitude: 35.68,
  longitude: 139.69,
};
const unlocated = { ...central, station_id: "station:unlocated", name: "Unlocated station", latitude: null };
const latest = { data: null, error: null, loading: false };

beforeEach(() => {
  vi.stubGlobal("fetch", async () => Response.json(
    { error: { message: "Outline unavailable in this test" } },
    { status: 503 },
  ));
});
afterEach(() => vi.unstubAllGlobals());

describe("station map", () => {
  it("lets a colocated pin select any of its stations when the basemap is unavailable", async () => {
    const choose = vi.fn();
    render(<StationMap
      stations={[central, second]}
      selected={central}
      latest={latest}
      onChoose={choose}
    />);
    expect(await screen.findByText(/The land outline is unavailable/)).toBeTruthy();
    fireEvent.keyDown(screen.getByRole("button", { name: "2 stations at this location" }), { key: "Enter" });

    const popup = within(await screen.findByRole("list", { name: "Stations at this location" }));
    fireEvent.click(popup.getByRole("button", { name: "Partner sensor station" }));
    expect(choose).toHaveBeenCalledOnce();
    expect(choose).toHaveBeenCalledWith("station:partner");
  });

  it("updates the visible markers as map search and country filters change", async () => {
    render(<StationMap
      stations={[central, tokyo, unlocated]}
      selected={central}
      latest={latest}
      onChoose={() => {}}
    />);
    const user = userEvent.setup();
    expect(await screen.findByRole("button", { name: "Đà Nẵng Central" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Unlocated station" })).toBeNull();
    expect(screen.getByText("1 station has no usable coordinates.")).toBeTruthy();
    await user.selectOptions(screen.getByRole("combobox", { name: "Map country" }), "JP");
    expect(screen.queryByRole("button", { name: "Đà Nẵng Central" })).toBeNull();
    expect(screen.getByRole("button", { name: "Tokyo" })).toBeTruthy();

    await user.type(screen.getByRole("searchbox", { name: "Search the map" }), "wellington");
    expect(screen.getByText("No mapped stations match these filters.")).toBeTruthy();
    const clear = screen.getByRole("button", { name: "Clear map filters" });
    clear.focus();
    await user.keyboard("{Enter}");
    expect(document.activeElement).toBe(screen.getByRole("searchbox", { name: "Search the map" }));
    expect(screen.getByRole("button", { name: "Đà Nẵng Central" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Tokyo" })).toBeTruthy();
  });

  it("colors markers by latest PM2.5 severity and renders the legend", async () => {
    const good = { ...central, latest_pm25_ug_m3: 8.2 };
    const unhealthy = { ...tokyo, latest_pm25_ug_m3: 95.4 };
    render(<StationMap
      stations={[good, unhealthy]}
      selected={good}
      latest={latest}
      onChoose={() => {}}
    />);
    expect(screen.getByLabelText("PM2.5 color scale")).toBeTruthy();
    const goodMarker = await screen.findByRole("button", { name: "Đà Nẵng Central" });
    const unhealthyMarker = screen.getByRole("button", { name: "Tokyo" });
    expect(goodMarker.className).toContain("pm25-good");
    expect(unhealthyMarker.className).toContain("pm25-unhealthy");
  });
});
