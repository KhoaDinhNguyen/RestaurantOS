import type { HistoryEntry } from "./OrderHistory";

/**
 * My order history, kept in this browser's localStorage so it survives a
 * page reload. Only what was sent and answered is kept (the request, the
 * product names, the gateway's answer); every row reads its live status from
 * the database again after a reload.
 *
 * Not in mock mode: the mock server's orders live in the browser tab and are
 * gone after a reload, so saved rows would only answer 404.
 *
 * Every access to `localStorage` is inside a `try`: even reading the global
 * throws when the browser blocks storage, and the history then simply lives
 * in this page only.
 */
const KEY = "restaurantos:customer:order-history:v1";

/** Enough for any demonstration; the oldest rows go first. */
const MAX_ENTRIES = 200;

const isMock = () => import.meta.env.MODE === "mock";

export function loadHistory(): HistoryEntry[] {
  if (isMock()) return [];
  try {
    const saved: unknown = JSON.parse(localStorage.getItem(KEY) ?? "[]");
    return Array.isArray(saved) ? saved.filter(isEntry) : [];
  } catch {
    return []; // missing, blocked or unreadable: start afresh
  }
}

export function saveHistory(entries: HistoryEntry[]): void {
  if (isMock()) return;
  try {
    if (entries.length === 0) localStorage.removeItem(KEY);
    else
      localStorage.setItem(KEY, JSON.stringify(entries.slice(0, MAX_ENTRIES)));
  } catch {
    // Storage missing, full or blocked: the history still works for this page.
  }
}

type Fields = Record<string, unknown>;

const isObject = (value: unknown): value is Fields =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const isStringOrNull = (value: unknown) =>
  value === null || typeof value === "string";

/**
 * A saved row from an older or foreign version is skipped, not trusted: it is
 * kept only if every field the history row reads has the right type.
 */
function isEntry(value: unknown): value is HistoryEntry {
  if (!isObject(value)) return false;
  const { request, answer, names } = value;
  return isRequest(request) && isAnswer(answer) && isNames(names);
}

function isRequest(value: unknown): boolean {
  return (
    isObject(value) &&
    typeof value.external_order_id === "string" &&
    typeof value.vendor_id === "string" &&
    typeof value.order_day === "number" &&
    typeof value.order_time === "string" &&
    Array.isArray(value.items) &&
    value.items.every(
      (item) =>
        isObject(item) &&
        typeof item.product_id === "string" &&
        typeof item.quantity === "number",
    )
  );
}

/** Only answers with a body are recorded (`OrderForm`, "Ask again"). */
function isAnswer(value: unknown): boolean {
  if (!isObject(value) || typeof value.status !== "number") return false;
  const body = value.data;
  return (
    isObject(body) &&
    typeof body.queued === "boolean" &&
    typeof body.region_id === "string" &&
    isStringOrNull(body.order_id) &&
    (body.order_day === null || typeof body.order_day === "number") &&
    isStringOrNull(body.outcome) &&
    isStringOrNull(body.status) &&
    isStringOrNull(body.refusal_reason)
  );
}

function isNames(value: unknown): boolean {
  return (
    isObject(value) &&
    Object.values(value).every((name) => typeof name === "string")
  );
}
