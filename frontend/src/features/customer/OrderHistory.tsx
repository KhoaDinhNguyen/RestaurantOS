import { useEffect, useRef, useState } from "react";
import type { ApiResult } from "../../api/client";
import { gatewayApi, getOrder, placeOrder } from "../../api/endpoints";
import type { Order, OrderRequest, OrderResponse } from "../../api/types";
import { ApiStatus } from "../../components/ApiStatus";
import { Panel } from "../../components/Panel";
import { StatusBadge } from "../../components/StatusBadge";
import {
  subtleButtonClass,
  tableClass,
  tdClass,
  thClass,
} from "../../components/styles";
import { useAction } from "../../hooks/useAction";
import { usePolling } from "../../hooks/usePolling";

/**
 * One order sent from this page: the exact request (so asking again sends
 * the identical body, with the same `external_order_id`), the names of its
 * products as the menu showed them, and the latest answer the gateway gave.
 */
export interface HistoryEntry {
  request: OrderRequest;
  /** Product id to name, as shown on the menu; an id typed by hand has none. */
  names: Record<string, string>;
  answer: ApiResult<OrderResponse>;
}

/** An order's status does not change any more once it is one of these. */
const FINAL = new Set(["picked_up", "canceled"]);

/**
 * Every order placed from this page, newest first, each with its live status
 * (`GET /vendors/{id}/orders/{order_id}?day=` through the gateway, every 2 s).
 * The list is kept in this browser (`historyStore.ts`), so it survives a
 * reload; no route lists a customer's orders.
 */
export function OrderHistory({
  entries,
  onAnswer,
  onClear,
}: {
  entries: HistoryEntry[];
  onAnswer: (entry: HistoryEntry, answer: ApiResult<OrderResponse>) => void;
  onClear: () => void;
}) {
  return (
    <Panel
      title="My order history"
      actions={
        entries.length > 0 && (
          <span className="flex items-center gap-2 text-xs text-slate-500">
            {entries.length} order{entries.length === 1 ? "" : "s"}, kept in
            this browser
            <button className={subtleButtonClass} onClick={onClear}>
              Clear history
            </button>
          </span>
        )
      }
    >
      {entries.length === 0 ? (
        <p className="text-sm text-slate-400">
          No orders yet. Orders you place on this page appear here with their
          live status.
        </p>
      ) : (
        <div className="max-h-80 overflow-y-auto">
          <table className={tableClass}>
            <thead className="sticky top-0 bg-white">
              <tr>
                <th className={thClass}>placed</th>
                <th className={thClass}>restaurant</th>
                <th className={thClass}>items</th>
                <th className={thClass}>region</th>
                <th className={thClass}>status</th>
              </tr>
            </thead>
            <tbody>
              {entries.map((entry) => (
                <HistoryRow
                  key={entry.request.external_order_id}
                  entry={entry}
                  onAnswer={onAnswer}
                />
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Panel>
  );
}

function HistoryRow({
  entry,
  onAnswer,
}: {
  entry: HistoryEntry;
  onAnswer: (entry: HistoryEntry, answer: ApiResult<OrderResponse>) => void;
}) {
  const { request, names, answer } = entry;
  const body = answer.data;
  const orderId = body?.order_id ?? null;
  const day = body?.order_day ?? request.order_day;

  // The order as its region holds it now. `lastData` keeps the last status
  // seen while the region cannot be reached. Once the status is final the
  // interval drops to 0, which stops the polling and keeps the last answer.
  const [finished, setFinished] = useState(false);
  const order = usePolling(
    orderId && `history|${request.vendor_id}|${orderId}`,
    () => getOrder(gatewayApi, request.vendor_id, orderId!, day),
    finished ? 0 : 2000,
  );
  const known: Order | null = order.lastData;
  if (!finished && known !== null && FINAL.has(known.status)) setFinished(true);

  // An answer that comes back after the row is gone (Clear history, or the
  // page left while the request was out) belongs to no row: drop it.
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  const askAgain = useAction(placeOrder);
  const sendAgain = async () => {
    const again = await askAgain.run(request);
    if (again.data && mounted.current) onAnswer(entry, again);
  };

  const items = known
    ? known.items.map((i) => ({
        key: String(i.line_no),
        text: `${i.quantity} × ${i.name}`,
      }))
    : request.items.map((i) => ({
        key: i.product_id,
        text: `${i.quantity} × ${names[i.product_id] ?? i.product_id}`,
      }));

  const parked = body?.queued === true && orderId === null;
  const refused = answer.status === 409 || body?.outcome === "refused";
  const pollError =
    order.result && !order.result.data ? describe(order.result) : null;

  return (
    <tr className="align-top">
      <td className={`${tdClass} whitespace-nowrap text-xs`}>
        day {request.order_day} {request.order_time}
      </td>
      <td className={`${tdClass} font-mono text-xs`}>{request.vendor_id}</td>
      <td className={tdClass}>
        <ul className="text-xs">
          {items.map((i) => (
            <li key={i.key}>{i.text}</li>
          ))}
        </ul>
      </td>
      <td className={tdClass}>{body?.region_id ?? "—"}</td>
      <td className={`${tdClass} text-xs`}>
        {refused ? (
          <span className="text-rose-800">
            <StatusBadge value="refused" /> {body?.refusal_reason}
          </span>
        ) : parked ? (
          <>
            <span className="text-amber-900">
              <StatusBadge value="parked" /> waiting for the region
            </span>
            <div className="mt-1">
              <button
                className={subtleButtonClass}
                disabled={askAgain.pending}
                onClick={() => void sendAgain()}
              >
                Ask again (same order id)
              </button>
            </div>
            {askAgain.result && !askAgain.result.data && (
              <div className="mt-1">
                <ApiStatus result={askAgain.result} />
              </div>
            )}
          </>
        ) : (
          <>
            {known ? (
              <StatusBadge value={known.status} />
            ) : body?.status ? (
              <StatusBadge value={body.status} />
            ) : (
              <span className="text-slate-400">…</span>
            )}
            {known && !finished && pollError === null && (
              <span className="block text-slate-500">
                since {known.status_changed_at}
              </span>
            )}
            {pollError && !finished && (
              <span className="block text-amber-900">{pollError}</span>
            )}
          </>
        )}
        {orderId && (
          <div className="font-mono text-[10px] text-slate-400">{orderId}</div>
        )}
      </td>
    </tr>
  );
}

/** Why the live status could not be read, in a few words. */
function describe(result: ApiResult<unknown>): string {
  const error = result.error;
  if (result.status === 503 && error?.error === "region_unreachable")
    return `region ${error.region_id} cannot be reached; last status shown`;
  if (result.status === 0) return "no answer from the gateway";
  return `${result.status}: ${error?.error ?? "error"}`;
}
