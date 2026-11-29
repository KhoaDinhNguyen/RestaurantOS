import { useCallback, useEffect, useState } from "react";
import type { ApiResult } from "../api/client";
import type { OrderRequest, OrderResponse } from "../api/types";
import { Field } from "../components/Panel";
import { inputClass } from "../components/styles";
import { DishNearbySearch } from "../features/customer/DishNearbySearch";
import { OrderForm } from "../features/customer/OrderForm";
import {
  OrderHistory,
  type HistoryEntry,
} from "../features/customer/OrderHistory";
import { loadHistory, saveHistory } from "../features/customer/historyStore";
import { VendorSearch } from "../features/customer/VendorSearch";
import { PageLayout } from "./layout/PageLayout";

/** Parked at HQ (202): the region has not answered this order yet. */
const isParked = (answer: ApiResult<OrderResponse>) =>
  answer.data?.queued === true && answer.data.order_id === null;

/** A delivery-app user: find a restaurant or a dish, order, follow the orders. */
export function CustomerPage() {
  const [geohash, setGeohash] = useState("w21z7");
  const [vendorId, setVendorId] = useState<string | null>(null);
  // Kept in this browser, so a reload brings the list back; each row then
  // reads its live status from the database again.
  const [history, setHistory] = useState<HistoryEntry[]>(loadHistory);
  useEffect(() => saveHistory(history), [history]);

  // One row per order (per `external_order_id`): a new order goes on top; a
  // later answer to the same order (asking again after a 202, a duplicate)
  // replaces the row's answer where it stands. `insert: false` (an answer to
  // "Ask again" on a history row) only updates a row: if the row was cleared
  // while the request was out, the answer is dropped.
  const record = useCallback(
    (
      request: OrderRequest,
      answer: ApiResult<OrderResponse>,
      names: Record<string, string>,
      insert = true,
    ) =>
      setHistory((entries) => {
        const id = request.external_order_id;
        const index = entries.findIndex(
          (e) => e.request.external_order_id === id,
        );
        if (index === -1)
          return insert ? [{ request, names, answer }, ...entries] : entries;
        return entries.map((e, i) =>
          i === index
            ? {
                request,
                // Two "Ask again" requests can be out at once (the form's and
                // the row's). A 202 only says the region was not reached yet,
                // so one that comes back late must not hide the region's own
                // answer (stored or refused).
                answer:
                  isParked(answer) && !isParked(e.answer) ? e.answer : answer,
                names: { ...e.names, ...names },
              }
            : e,
        );
      }),
    [],
  );

  return (
    <PageLayout
      title="Customer"
      subtitle="Search, order and follow your orders. Every order goes through the gateway."
      toolbar={
        <Field label="my geohash cell">
          <input
            className={`${inputClass} w-28 font-mono`}
            value={geohash}
            onChange={(e) => setGeohash(e.target.value.trim())}
          />
        </Field>
      }
    >
      <OrderHistory
        entries={history}
        onAnswer={(entry, answer) =>
          record(entry.request, answer, entry.names, false)
        }
        onClear={() => setHistory([])}
      />
      <div className="grid gap-4 lg:grid-cols-2">
        <VendorSearch
          geohash={geohash}
          selected={vendorId}
          onSelect={(id) => {
            setVendorId(id);
          }}
        />
        <DishNearbySearch geohash={geohash} />
      </div>
      {vendorId && (
        <OrderForm
          key={vendorId}
          vendorId={vendorId}
          geohash={geohash}
          onAnswer={record}
        />
      )}
    </PageLayout>
  );
}
