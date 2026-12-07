import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import { Chart, hours, scale, segments } from "./Chart";
import { HOUR, duration, label, percent, time } from "./format";

describe("segments", () => {
  it("never bridges a null", () => {
    expect(segments([1, 2, null, 3, null, null, 0, 5])).toEqual([[0, 1], [3, 3], [6, 7]]);
    expect(segments([null, null])).toEqual([]);
  });
});

describe("scale", () => {
  it("covers the values with round ticks", () => {
    const axis = scale([3, 47], true);
    expect(axis.min).toBe(0);
    expect(axis.max).toBeGreaterThanOrEqual(47);
    expect(scale([]).ticks.length).toBeGreaterThan(1);
    expect(scale([5, 5]).max).toBeGreaterThan(5);
  });
});

describe("format", () => {
  it("keeps unknown apart from zero", () => {
    expect(percent(null)).toBe("–");
    expect(percent(0)).toBe("0%");
    expect(duration(null)).toBe("Unknown");
    expect(duration(0)).toBe("0 min");
  });
  it("shows UTC and readable codes", () => {
    expect(time("2026-03-01T06:00:00Z", "UTC")).toContain("06:00 UTC");
    expect(label("temperature_2m:missing_value")).toBe("Temperature: missing value");
  });
});

describe("Chart", () => {
  const times = hours(0, 5 * HOUR);
  const draw = () => render(
    <Chart label="Test" unit="µg/m³" times={times} gaps={[false, false, true, false, false]}
      rail={[null, null, { glyph: "✕", label: "Not usable" }, null, null]}
      series={[{ id: "a", label: "PM2.5", color: "blue", values: [1, 2, null, 4, 5] }]}
      table={{ head: ["Hour", "Value"], rows: [["00:00", "1"]] }} />,
  );

  it("draws one line per run and shades the gap", () => {
    const { container } = draw();
    expect(container.querySelectorAll(".segment")).toHaveLength(2);
    expect(container.querySelectorAll("rect.gap")).toHaveLength(1);
    expect(screen.getByText("View as table")).toBeTruthy();
  });

  it("reads each hour from the keyboard", async () => {
    draw();
    const user = userEvent.setup();
    await user.tab();
    expect(document.activeElement).toBe(screen.getByRole("group", { name: "Test" }));
    await user.keyboard("{ArrowRight}");
    expect(screen.getByText("1 µg/m³")).toBeTruthy();
    await user.keyboard("{ArrowRight}{ArrowRight}");
    expect(screen.getByText("No value")).toBeTruthy();
    expect(screen.getByText("Not usable")).toBeTruthy();
    await user.keyboard("{Escape}");
    expect(screen.queryByText("No value")).toBeNull();
  });
});
