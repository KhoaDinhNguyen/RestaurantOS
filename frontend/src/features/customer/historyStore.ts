import type { HistoryEntry } from "./OrderHistory";

/**
 * My order history, kept in this browser's localStorage so it survives a
 * page reload. Only what was sent and answered is kept (the request, the
 * product names, the gateway's answer); every row reads its live status from
 * the database again after a reload.
 *
 * Not in mock mode: the mock server's orders live in the browser tab and are
 * gone after a reload, so saved rows would only answer 404.
 */
const KEY = "restaurantos:customer:order-history:v1";

/** Enough for any demonstration; the oldest rows go first. */
const MAX_ENTRIES = 200;

const enabled = () =>
  import.meta.env.MODE !== "mock" && typeof localStorage !== "undefined";

export function loadHistory(): HistoryEntry[] {
  if (!enabled()) return [];
  try {
    const saved: unknown = JSON.parse(localStorage.getItem(KEY) ?? "[]");
    return Array.isArray(saved) ? saved.filter(isEntry) : [];
  } catch {
    return []; // unreadable: start afresh rather than break the view
  }
}

export function saveHistory(entries: HistoryEntry[]): void {
  if (!enabled()) return;
  try {
    if (entries.length === 0) localStorage.removeItem(KEY);
    else
      localStorage.setItem(KEY, JSON.stringify(entries.slice(0, MAX_ENTRIES)));
  } catch {
    // Storage full or blocked: the history still works for this page.
  }
}

/** A saved row from an older or foreign version is skipped, not trusted. */
function isEntry(value: unknown): value is HistoryEntry {
  if (typeof value !== "object" || value === null) return false;
  const { request, answer, names } = value as Record<string, unknown>;
  return (
    typeof request === "object" &&
    request !== null &&
    typeof (request as Record<string, unknown>).external_order_id ===
      "string" &&
    typeof (request as Record<string, unknown>).vendor_id === "string" &&
    Array.isArray((request as Record<string, unknown>).items) &&
    typeof answer === "object" &&
    answer !== null &&
    typeof (answer as Record<string, unknown>).status === "number" &&
    typeof names === "object" &&
    names !== null
  );
}
