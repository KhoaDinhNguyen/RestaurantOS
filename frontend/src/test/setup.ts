import "@testing-library/jest-dom/vitest";
import { cleanup } from "@testing-library/react";
import { afterEach } from "vitest";

afterEach(() => {
  cleanup();
  // The Customer view keeps its order history in localStorage; no test may
  // see another test's orders.
  localStorage.clear();
});
