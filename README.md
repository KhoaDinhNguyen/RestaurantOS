# RestaurantOS

A distributed order system for a restaurant chain, built as the group project for CSE 512 (Distributed Database Systems) at Arizona State University.

Restaurants are grouped into regions by location. Each region has its own PostgreSQL database with a live standby, takes its own orders and keeps its own stock. Head office (HQ) holds the menu, the directory of regions, and a copy of every order for reporting. A simulation replays three months of real food-delivery orders against the system, breaks links and nodes on purpose, and checks afterwards that no order was lost or stored twice.

## What it shows

| Course topic | In this system |
| --- | --- |
| Partitioning | restaurants are assigned to regions by geohash cell; a gateway routes each request to its region |
| Replication and consistency | a streaming standby per database; order status is always read from the region's primary; HQ's copy of the orders arrives in the background and may lag |
| Failover | a coordinator promotes the standby when a primary is lost; a region epoch stops the old primary from accepting writes afterwards |
| Working through a partition | orders for an unreachable region are parked and delivered later; a region keeps working when cut off from HQ; an order sent twice is stored once |
| Distributed queries | questions that span regions are answered by scatter-gather, with three join strategies to compare |

## Current state

The implemented system includes the regional order path, streaming standbys and failover, HQ replication, distributed queries, dataset playback, fault injection, snapshots, and the invariant checker. A four-view React web UI covers HQ, regional kitchens, customers, and operations. Services can run as host processes during development or in containers for measured runs.

## Quick start

This path starts the one-region development cluster from `infra/cluster.toml`, every backend service, the simulation control plane, and the web UI. For a multi-region cluster, change `regions` in that file and set `ROS_UI_REGIONS` to the same number.

### 1. Install the prerequisites and dataset

Follow `docs/setup.md` for Ubuntu 24.04 or WSL 2. It covers Docker, uv, Node.js, the PostgreSQL build tools, and the required ports. Put the cleaned dataset CSVs and `MANIFEST.csv` in `data/`; bootstrap needs them, but the unit tests and mock UI do not.

### 2. Install the project and configure it

```bash
cp .env.example .env
uv sync
uv run pre-commit install --install-hooks
cd frontend
nvm install
npm ci
cd ..
```

Set these values in `.env`:

```dotenv
ROS_NETWORK=host
ROS_UI_REGIONS=1
ROS_SIM_CONTROL_ALLOWED_ORIGINS=http://localhost:5173
```

The control-plane origin must exactly match the address used to open the UI. It is required for the Ops view's state-changing buttons; read-only panels work without it.

### 3. Build and load the cluster

**This rebuilds the cluster from empty volumes and deletes its existing data.** Skip straight to the next step if the current cluster is already bootstrapped with the data and shape you want.

```bash
uv run rosctl bootstrap
```

### 4. Start the backend and control plane

```bash
uv run rosctl up       # gateway, coordinator, HQ worker, relays, and edge APIs
uv run rosctl control  # playback, faults, nodes, scenarios, snapshots, and checks on :8002
```

`rosctl up` detaches its services and writes logs under `runs/services/`. `rosctl control` stays in the foreground; leave this terminal open.

### 5. Start the web UI

In a second terminal, from the repository root:

```bash
cd frontend
nvm use
npm run dev
```

Open `http://localhost:5173`. Vite forwards the UI's API calls to the gateway, coordinator, control plane, and regional edge APIs. `frontend/PAGES.md` has a walkthrough of all four views.

To try the UI without Docker, the backend, or the dataset, run `npm run dev:mock` instead. Mock mode uses made-up browser-local data and simulates a region cut off from HQ.

To stop the demo, press Ctrl-C in the control-plane and Vite terminals, then run `uv run rosctl down` to stop the host-mode backend services. The database containers stay running.

## Checks

```bash
uv run pytest -m "not integration and not cluster"
cd frontend
npm test -- --run
npm run build
```

## Where to read next

| If you want to | Read |
| --- | --- |
| understand the design | `docs/architecture.md` |
| use or develop the web UI | `frontend/README.md`, then `frontend/PAGES.md` |
| build a part of it | `docs/work-packages/README.md`, then the brief of your package |
| set up a machine | `docs/setup.md` |
| know how we work: branches, tests, reviews | `CONTRIBUTING.md` |
| know what is in the dataset | `docs/schema/data-dictionary.md` |
| point a coding agent at the repository | `AGENTS.md` |

## Layout

```text
db/        hand-written SQL: the schema, and the queries each component runs
src/       the Python package: common code, region logic, gateway, relay, coordinator, simulation
frontend/  the web UI (React)
infra/     the development cluster: Docker Compose, PostgreSQL scripts, Toxiproxy proxies
tests/     unit, integration and cluster tests
docs/      architecture, work-package briefs, setup, data dictionary
```

## Dataset

The order data is a cleaned version of the Delivery Hero Recommendation Dataset, limited to Singapore, with ingredients from RecipeNLG. It is not public and is not in this repository; `docs/setup.md` says where team members get it. Tests run on a small hand-made dataset instead.

## License

GNU Affero General Public License v3. See `LICENSE`.
