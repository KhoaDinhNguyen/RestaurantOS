import { act, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { fetchTransport, setTransport } from "../../api/client";
import type { OrderRequest } from "../../api/types";
import { createMockServer } from "../../mocks/mockServer";
import { CustomerPage } from "../../pages/CustomerPage";
import { SimClockContext, type SimClockValue } from "../clock/context";
import { OrderHistory, type HistoryEntry } from "./OrderHistory";

const clock: SimClockValue = {
  clock: null,
  day: 20,
  time: "12:03:29",
  fromClock: true,
  pickedDay: "",
  pickedTime: "",
  setPickedDay: () => {},
  setPickedTime: () => {},
};

afterEach(() => setTransport(fetchTransport));

/** The Customer view on a mock server; pass the same server to "reload". */
function renderPage(server = createMockServer()) {
  const orders: OrderRequest[] = [];
  setTransport(async (method, url, body) => {
    if (method === "POST" && url.endsWith("/orders"))
      orders.push(body as OrderRequest);
    return server(method, url, body);
  });
  const view = render(
    <SimClockContext.Provider value={clock}>
      <CustomerPage />
    </SimClockContext.Provider>,
  );
  return { orders, server, unmount: view.unmount };
}

async function placeNoodleSoup() {
  const user = userEvent.setup();
  await user.click(screen.getByRole("button", { name: "Search w21z7" }));
  const restaurants = await screen.findByRole("list", { name: "restaurants" });
  const row = within(restaurants).getByText("00a1f3c2").closest("li")!;
  await user.click(within(row).getByRole("button", { name: "Open menu" }));
  await user.type(await screen.findByLabelText("quantity of Noodle soup"), "2");
  await user.click(screen.getByRole("button", { name: "Place order" }));
  await within(historyPanel()).findByText("received");
}

/** An order for r2, which the mock server keeps cut off: parked (202). */
async function placeParkedOrder() {
  const user = userEvent.setup();
  const cell = screen.getByLabelText("my geohash cell");
  await user.clear(cell);
  await user.type(cell, "w21zk");
  await user.click(screen.getByRole("button", { name: "Search w21zk" }));
  await user.click(await screen.findByRole("button", { name: "Open menu" }));
  await screen.findByText(/503: region r2 cannot be reached/);
  await user.type(screen.getByLabelText("product id"), "e5f6a7b8c9d0");
  await user.type(screen.getByLabelText("quantity"), "1");
  await user.click(screen.getByRole("button", { name: "Place order" }));
  await within(historyPanel()).findByText("parked");
}

/**
 * The Customer view on a mock server where the first "Ask again" is held
 * back until `release()`, then answers `lateAnswer`; any later one is stored
 * by the region (201, order id `ord-stored`).
 */
function renderWithLateRetry({
  lateAnswer,
}: {
  lateAnswer: "parked" | "accepted";
}) {
  const server = createMockServer();
  let posts = 0;
  let release = () => {};
  const held = new Promise<void>((resolve) => (release = resolve));
  const stored = (parked: unknown) => ({
    status: 201,
    body: {
      ...(parked as object),
      queued: false,
      outcome: "accepted",
      order_id: "ord-stored",
      order_day: clock.day,
      status: "received",
    },
  });
  setTransport(async (method, url, body) => {
    const answer = await server(method, url, body);
    if (method !== "POST" || !url.endsWith("/orders")) return answer;
    posts += 1;
    if (posts === 1) return answer; // the first send: parked
    if (posts === 2) {
      await held;
      return lateAnswer === "parked" ? answer : stored(answer.body);
    }
    return stored(answer.body);
  });
  render(
    <SimClockContext.Provider value={clock}>
      <CustomerPage />
    </SimClockContext.Provider>,
  );
  return {
    // Lets the held answer through and waits until the page has handled it.
    release: () =>
      act(async () => {
        release();
        await new Promise((resolve) => setTimeout(resolve, 0));
      }),
  };
}

const KEY = "restaurantos:customer:order-history:v1";

const historyPanel = () =>
  screen.getByRole("heading", { name: "My order history" }).closest("section")!;

describe("My order history", () => {
  it("is above the searches and empty at first", () => {
    renderPage();
    const history = screen.getByRole("heading", { name: "My order history" });
    const restaurants = screen.getByRole("heading", {
      name: "Restaurants in my cell",
    });
    expect(
      history.compareDocumentPosition(restaurants) &
        Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
    expect(within(historyPanel()).getByText(/No orders yet/)).toBeVisible();
  });

  it("lists a stored order with its restaurant, items and live status", async () => {
    renderPage();
    const user = userEvent.setup();
    await user.click(screen.getByRole("button", { name: "Search w21z7" }));
    const restaurants = await screen.findByRole("list", {
      name: "restaurants",
    });
    const row = within(restaurants).getByText("00a1f3c2").closest("li")!;
    await user.click(within(row).getByRole("button", { name: "Open menu" }));
    await user.type(
      await screen.findByLabelText("quantity of Noodle soup"),
      "2",
    );
    await user.click(screen.getByRole("button", { name: "Place order" }));

    const history = within(historyPanel());
    expect(await history.findByText("00a1f3c2")).toBeVisible();
    expect(await history.findByText("2 × Noodle soup")).toBeVisible();
    expect(history.getByText("r1")).toBeVisible();
    expect(await history.findByText("received")).toBeVisible();
  });

  it("shows a parked order and asks again with the same order id, in the same row", async () => {
    const { orders } = renderPage();
    const user = userEvent.setup();
    await placeParkedOrder();

    const history = within(historyPanel());
    expect(history.getByText("parked")).toBeVisible();
    expect(history.getByText("1 × e5f6a7b8c9d0")).toBeVisible();

    await user.click(
      history.getByRole("button", { name: "Ask again (same order id)" }),
    );
    await vi.waitFor(() => expect(orders).toHaveLength(2));
    expect(orders[1]).toEqual(orders[0]);
    expect(history.getAllByText("9e02b5f4")).toHaveLength(1);
  });

  it("comes back after a reload and reads the live status again", async () => {
    const first = renderPage();
    await placeNoodleSoup();
    first.unmount();

    // A reload: a new page, the same browser storage, the same database.
    const calls: string[] = [];
    setTransport(async (method, url, body) => {
      calls.push(`${method} ${url}`);
      return first.server(method, url, body);
    });
    render(
      <SimClockContext.Provider value={clock}>
        <CustomerPage />
      </SimClockContext.Provider>,
    );
    const history = within(historyPanel());
    expect(history.getByText("00a1f3c2")).toBeVisible();
    expect(await history.findByText("received")).toBeVisible();
    expect(history.getByText("2 × Noodle soup")).toBeVisible();
    expect(
      calls.some((c) => c.startsWith("GET /api/v1/vendors/00a1f3c2/orders/")),
    ).toBe(true);
  });

  it("Clear history empties the list, also after a reload", async () => {
    const { unmount, server } = renderPage();
    await placeNoodleSoup();
    const user = userEvent.setup();
    await user.click(
      within(historyPanel()).getByRole("button", { name: "Clear history" }),
    );
    expect(within(historyPanel()).getByText(/No orders yet/)).toBeVisible();

    unmount();
    renderPage(server);
    expect(within(historyPanel()).getByText(/No orders yet/)).toBeVisible();
  });

  it("skips a saved row with a malformed item and keeps the others", async () => {
    const first = renderPage();
    await placeNoodleSoup();
    first.unmount();
    const saved = JSON.parse(localStorage.getItem(KEY)!) as {
      request: object;
    }[];
    const broken = {
      ...saved[0],
      request: { ...saved[0].request, external_order_id: "x", items: [null] },
    };
    localStorage.setItem(KEY, JSON.stringify([broken, ...saved]));

    renderPage(first.server);
    const history = within(historyPanel());
    expect(history.getByText(/1 order, kept in this browser/)).toBeVisible();
    expect(history.getAllByText("00a1f3c2")).toHaveLength(1);
  });

  it("keeps working when the browser blocks storage", async () => {
    const blocked = vi
      .spyOn(globalThis, "localStorage", "get")
      .mockImplementation(() => {
        throw new DOMException("storage is blocked", "SecurityError");
      });
    try {
      renderPage();
      expect(within(historyPanel()).getByText(/No orders yet/)).toBeVisible();
      await placeNoodleSoup();
      expect(within(historyPanel()).getByText("00a1f3c2")).toBeVisible();
    } finally {
      blocked.mockRestore();
    }
  });

  it("drops an Ask again answer that comes back after Clear history", async () => {
    const late = renderWithLateRetry({ lateAnswer: "accepted" });
    const user = userEvent.setup();
    await placeParkedOrder();
    await user.click(
      within(historyPanel()).getByRole("button", {
        name: "Ask again (same order id)",
      }),
    );
    await user.click(
      within(historyPanel()).getByRole("button", { name: "Clear history" }),
    );
    await late.release();
    expect(within(historyPanel()).getByText(/No orders yet/)).toBeVisible();
  });

  it("does not let a late 202 hide the region's answer to the same order", async () => {
    const late = renderWithLateRetry({ lateAnswer: "parked" });
    const user = userEvent.setup();
    await placeParkedOrder();
    const history = within(historyPanel());
    // The row's request is held back; the form's goes through and is stored.
    await user.click(
      history.getByRole("button", { name: "Ask again (same order id)" }),
    );
    const formAskAgain = screen
      .getAllByRole("button", { name: "Ask again (same order id)" })
      .find((button) => !historyPanel().contains(button))!;
    await user.click(formAskAgain);
    expect(await history.findByText("ord-stored")).toBeVisible();

    await late.release(); // the row's 202 arrives last
    expect(history.getByText("ord-stored")).toBeVisible();
    expect(history.queryByText("parked")).toBeNull();
  });

  it("a row hands on its Ask again answer only while it is still shown", async () => {
    const parked: HistoryEntry = {
      request: {
        channel: "web",
        external_order_id: "ext-1",
        vendor_id: "v-1",
        customer_id: null,
        customer_geohash: null,
        order_day: 20,
        order_time: "12:00:00",
        items: [{ product_id: "p-1", quantity: 1 }],
      },
      names: {},
      answer: {
        status: 202,
        data: {
          outcome: null,
          duplicate: false,
          order_id: null,
          order_day: null,
          status: null,
          menu_version: null,
          committed_at: null,
          refusal_reason: null,
          queued: true,
          region_id: "r2",
          received_at: "2026-11-23T10:00:00Z",
          acked_at: "2026-11-23T10:00:00Z",
        },
        error: null,
        elapsedMs: 1,
      },
    };
    let release = () => {};
    setTransport(async () => {
      await new Promise<void>((resolve) => (release = resolve));
      return { status: 202, body: parked.answer.data };
    });
    const user = userEvent.setup();
    const askAgain = () =>
      user.click(
        screen.getByRole("button", { name: "Ask again (same order id)" }),
      );
    const answered = () =>
      act(async () => {
        release();
        await new Promise((resolve) => setTimeout(resolve, 0));
      });

    const onAnswer = vi.fn();
    const view = render(
      <OrderHistory
        entries={[parked]}
        onAnswer={onAnswer}
        onClear={() => {}}
      />,
    );
    await askAgain();
    await answered();
    expect(onAnswer).toHaveBeenCalledTimes(1); // still shown: handed on

    await askAgain();
    view.rerender(
      <OrderHistory entries={[]} onAnswer={onAnswer} onClear={() => {}} />,
    );
    await answered();
    expect(onAnswer).toHaveBeenCalledTimes(1); // row gone: dropped
  });

  it("ignores a saved history it cannot read", () => {
    localStorage.setItem(
      "restaurantos:customer:order-history:v1",
      JSON.stringify([{ request: "not an order" }, 42]),
    );
    renderPage();
    expect(within(historyPanel()).getByText(/No orders yet/)).toBeVisible();
  });
});
