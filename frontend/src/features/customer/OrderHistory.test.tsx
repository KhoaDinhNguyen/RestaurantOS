import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { fetchTransport, setTransport } from "../../api/client";
import type { OrderRequest } from "../../api/types";
import { createMockServer } from "../../mocks/mockServer";
import { CustomerPage } from "../../pages/CustomerPage";
import { SimClockContext, type SimClockValue } from "../clock/context";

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
    const cell = screen.getByLabelText("my geohash cell");
    await user.clear(cell);
    await user.type(cell, "w21zk");
    await user.click(screen.getByRole("button", { name: "Search w21zk" }));
    await user.click(await screen.findByRole("button", { name: "Open menu" }));
    await screen.findByText(/503: region r2 cannot be reached/);
    await user.type(screen.getByLabelText("product id"), "e5f6a7b8c9d0");
    await user.type(screen.getByLabelText("quantity"), "1");
    await user.click(screen.getByRole("button", { name: "Place order" }));

    const history = within(historyPanel());
    expect(await history.findByText("parked")).toBeVisible();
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

  it("ignores a saved history it cannot read", () => {
    localStorage.setItem(
      "restaurantos:customer:order-history:v1",
      JSON.stringify([{ request: "not an order" }, 42]),
    );
    renderPage();
    expect(within(historyPanel()).getByText(/No orders yet/)).toBeVisible();
  });
});
