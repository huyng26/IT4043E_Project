import { useEffect, useState } from "react";
import type { CityHistory, Pm25Row, Reply } from "./types";

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code: string,
  ) {
    super(message);
  }
}

export function url(path: string, params: Record<string, string | number | null | undefined>): string {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) if (value != null && value !== "") query.set(key, String(value));
  const text = query.toString();
  return text ? `${path}?${text}` : path;
}

export async function getJson<T>(target: string, signal?: AbortSignal, method = "GET"): Promise<T> {
  let response: Response;
  try {
    response = await fetch(target, { signal, method, headers: { accept: "application/json" } });
  } catch (error) {
    if (signal?.aborted) throw error;
    throw new ApiError("The API could not be reached.", 0, "network");
  }
  const body = await response.json().catch(() => null);
  if (!response.ok || body === null) {
    const detail = body?.error;
    throw new ApiError(detail?.message ?? `The API answered ${response.status}.`, response.status, detail?.code ?? "error");
  }
  return body as T;
}

/** Follow cursors to the end. A new data generation midway restarts the sequence once. */
export async function getAllPages<T>(target: string, signal?: AbortSignal, retry = true): Promise<Reply<T[]>> {
  const rows: T[] = [];
  let cursor: string | null | undefined;
  for (;;) {
    let reply: Reply<T[]>;
    try {
      reply = await getJson(cursor ? `${target}&cursor=${encodeURIComponent(cursor)}` : target, signal);
    } catch (error) {
      if (retry && cursor && error instanceof ApiError && error.status === 409) return getAllPages(target, signal, false);
      throw error;
    }
    rows.push(...reply.data);
    cursor = reply.page?.next_cursor;
    if (!cursor) return { ...reply, data: rows };
  }
}

/** Hourly PM2.5 of one station (paged) or the combined series of its city point (one reply). */
export async function getPm25History(target: string, signal?: AbortSignal): Promise<Reply<Pm25Row[]>> {
  if (!target.startsWith("/api/v1/cities/")) return getAllPages<Pm25Row>(target, signal);
  const reply = await getJson<Reply<CityHistory>>(target, signal);
  return { ...reply, data: reply.data.rows };
}

export interface Load<T> {
  data: T | null;
  error: ApiError | null;
  loading: boolean;
}

/**
 * Load `target` (null: nothing to load). Changing the target aborts the old request
 * and drops its data at once, so two stations or runs never mix on screen. A
 * refresh of the same target keeps showing the previous data until the new arrives.
 */
export function useApi<T>(
  target: string | null,
  refresh = 0,
  loader: (target: string, signal: AbortSignal) => Promise<T> = getJson,
): Load<T> {
  const [state, setState] = useState<Load<T> & { target: string | null }>({
    target: null, data: null, error: null, loading: false,
  });
  useEffect(() => {
    if (target === null) return;
    const controller = new AbortController();
    setState((old) =>
      old.target === target ? { ...old, loading: true } : { target, data: null, error: null, loading: true },
    );
    loader(target, controller.signal).then(
      (data) => {
        if (!controller.signal.aborted) setState({ target, data, error: null, loading: false });
      },
      (error) => {
        if (controller.signal.aborted) return;
        const known = error instanceof ApiError ? error : new ApiError("Something went wrong.", 0, "client");
        setState({ target, data: null, error: known, loading: false });
      },
    );
    return () => controller.abort();
    // The loader is one of the module-level functions, fixed per call site.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [target, refresh]);
  if (target === null) return { data: null, error: null, loading: false };
  // Between a target change and its effect, never hand out the previous target's data.
  return state.target === target ? state : { data: null, error: null, loading: true };
}
