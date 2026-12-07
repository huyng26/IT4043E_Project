import { act, renderHook, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiError, getAllPages, getJson, url, useApi } from "./api";

const reply = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });
afterEach(() => vi.unstubAllGlobals());

describe("useApi", () => {
  it("aborts the old request and never shows its data for the new target", async () => {
    const pending = new Map<string, { resolve: (r: Response) => void; signal: AbortSignal }>();
    vi.stubGlobal("fetch", (target: string, init: RequestInit) =>
      new Promise<Response>((resolve) => pending.set(target, { resolve, signal: init.signal! })));
    const { result, rerender } = renderHook(({ target }) => useApi<{ id: string }>(target), { initialProps: { target: "/a" } });
    rerender({ target: "/b" });
    expect(pending.get("/a")!.signal.aborted).toBe(true);
    await act(async () => pending.get("/b")!.resolve(reply({ id: "b" })));
    await act(async () => pending.get("/a")!.resolve(reply({ id: "a" }))); // the late answer
    expect(result.current.data).toEqual({ id: "b" });
  });

  it("drops data on a target change but keeps it on a refresh", async () => {
    vi.stubGlobal("fetch", async (target: string) => reply({ id: target }));
    const seen: unknown[] = [];
    const { result, rerender } = renderHook(
      ({ target, refresh }) => {
        const load = useApi<{ id: string }>(target, refresh);
        seen.push([target, load.data?.id ?? null]);
        return load;
      }, { initialProps: { target: "/a", refresh: 0 } });
    await waitFor(() => expect(result.current.data).toEqual({ id: "/a" }));
    rerender({ target: "/a", refresh: 1 });
    expect(result.current.data).toEqual({ id: "/a" });
    await waitFor(() => expect(result.current.loading).toBe(false));
    rerender({ target: "/b", refresh: 1 });
    expect(result.current.data).toBeNull();
    await waitFor(() => expect(result.current.data).toEqual({ id: "/b" }));
    expect(seen).not.toContainEqual(["/b", "/a"]);
  });
});

describe("requests", () => {
  it("turns API errors into readable ones", async () => {
    vi.stubGlobal("fetch", async () => reply({ error: { code: "unavailable", message: "Down" } }, 503));
    await expect(getJson("/x")).rejects.toMatchObject({ message: "Down", status: 503, code: "unavailable" });
    vi.stubGlobal("fetch", async () => { throw new TypeError("failed"); });
    await expect(getJson("/x")).rejects.toBeInstanceOf(ApiError);
    vi.stubGlobal("fetch", async () => new Response("<html>", { status: 502 }));
    await expect(getJson("/x")).rejects.toMatchObject({ status: 502 });
  });

  it("follows cursors and restarts once when the generation changes", async () => {
    let changed = false;
    vi.stubGlobal("fetch", async (target: string) => {
      if (!target.includes("cursor")) return reply({ meta: {}, data: [1], page: { limit: 1, next_cursor: "c" } });
      if (!changed) {
        changed = true;
        return reply({ error: { code: "generation_changed", message: "" } }, 409);
      }
      return reply({ meta: {}, data: [2], page: { limit: 1, next_cursor: null } });
    });
    expect((await getAllPages<number>("/x?a=1")).data).toEqual([1, 2]);
  });

  it("leaves out empty parameters", () => {
    expect(url("/x", { scope: "live", run_id: null, domain: "" })).toBe("/x?scope=live");
  });
});
