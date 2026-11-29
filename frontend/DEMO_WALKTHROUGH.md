# Demo walkthrough: the Phase 3 video

This guide is for whoever records the Phase 3 presentation video. The video has to show the system's design, implementation and functionality in about five minutes, on the real Singapore orders.

- **Part 1, set up for the presentation.** Everything that must be running and ready before you press record. Not filmed.
- **Part 2, the five-minute run.** What to click, in order, while the screen recorder runs. Each step says what to point at and which part of the design it proves (sections of the Phase 2 document).

Every command runs in a **WSL Ubuntu terminal** from the repository root (`~/RestaurantOS`), unless the step says `cd frontend`.

---

## Part 1: Set up for the presentation

Steps marked **(once)** are only needed the first time. Before every take, do 1.4, 1.5, 1.6 and 1.8 again, so each video starts from the same data.

### 1.1 Check the machine is ready

- **Docker Desktop is running.** In the Ubuntu terminal, `docker volume ls` prints a list, even an empty one, and no error.
- **Dependencies are installed and the dataset is in place:** `uv sync` and `cd frontend && npm ci` have been run, and the nine DHRD CSV files are in `data/`. If not, follow `docs/setup.md` first.
- **WSL has at least 10 GB of memory.** Three regions run nine PostgreSQL containers.

### 1.2 Describe a three-region cluster (once)

The committed `infra/cluster.toml` describes one region. Make a three-region copy outside the repository:

```bash
cp infra/cluster.toml ~/restaurantos-demo.toml
nano ~/restaurantos-demo.toml      # in [cluster], change "regions = 1" to "regions = 3", save
```

### 1.3 Settings in `.env` (once)

Make sure `.env` at the repository root has these lines, each once:

```bash
ROS_NETWORK=host
ROS_CLUSTER_FILE=infra/generated/cluster.toml
ROS_UI_REGIONS=3
ROS_SIM_CONTROL_ALLOWED_ORIGINS=http://localhost:5173
```

| Setting                           | Why                                                                             |
| --------------------------------- | ------------------------------------------------------------------------------- |
| `ROS_NETWORK`                     | the services run on your machine and reach the databases through Toxiproxy      |
| `ROS_CLUSTER_FILE`                | every service uses the three-region cluster that bootstrap builds               |
| `ROS_UI_REGIONS`                  | the web UI gets a forward to each region's own API (`r1`, `r2`, `r3`)           |
| `ROS_SIM_CONTROL_ALLOWED_ORIGINS` | lets the Ops buttons (start playback, inject a fault) through the control plane |

### 1.4 Reset and load the databases

If a previous take is still running, stop it first:

1. On **Ops**, press **Stop**, then **Heal all**.
2. In terminal 1, run `uv run rosctl down`.
3. In terminal 2, press Ctrl+C on `rosctl control`.

Then rebuild every database from the CSV files:

```bash
uv run rosctl bootstrap --config ~/restaurantos-demo.toml --yes
```

Bootstrap deletes the old databases, starts HQ and three regions (each primary with its standby), splits the geohash cells into three ranges by order volume, and loads the restaurants, menus and starting stock. It takes several minutes. Because the CSV files never change, every take starts from exactly the same tables and rows.

### 1.5 Start the backend

Use two terminals and leave them open.

**Terminal 1, the system's services:**

```bash
uv run rosctl up
```

This starts the gateway (port 8000), the coordinator (8001), the HQ worker, and a relay and an edge API for each region (8011, 8012, 8013).

**Terminal 2, the control plane** (playback and faults), on port 8002:

```bash
uv run rosctl control
```

### 1.6 Start the web UI

**Terminal 3** (the first time only; leave it running between takes):

```bash
cd frontend
npm run dev
```

Open **<http://localhost:5173>** exactly as written. `127.0.0.1:5173` counts as another origin, and the Ops buttons would answer `403`. After a reset, reload the page, open **Customer** and press **Clear history** if it lists orders: they were in the databases the reset deleted.

On the **HQ** tab, check:

- eight database nodes (`hq`, `r1`, `r2` and `r3`, each with a primary and a standby), all `up`;
- three region rows, each with epoch `1`;
- **Cluster events** is empty.

### 1.7 Pick the restaurants for the demo (once)

Part 2 needs a restaurant in `r1` and one in `r2`. This lists the three largest menus in each region:

```bash
PGPASSWORD=ros psql -h 127.0.0.1 -p 5500 -U ros -d restaurantos -c "
SELECT region_id, geohash, vendor_id, products FROM (
  SELECT sd.region_id, v.geohash, v.vendor_id, count(*) AS products,
         row_number() OVER (PARTITION BY sd.region_id ORDER BY count(*) DESC) AS rank
  FROM vendors v
  JOIN shard_directory sd USING (geohash)
  JOIN products p USING (vendor_id)
  GROUP BY 1, 2, 3) t
WHERE rank <= 3 ORDER BY region_id, rank;"
```

The dataset only lists products that were ordered at least once, so a long menu means a busy restaurant. Then list a few products of the `r2` restaurant. During the cut in 2.6 its menu cannot load, so you will type one of these ids by hand:

```bash
PGPASSWORD=ros psql -h 127.0.0.1 -p 5500 -U ros -d restaurantos -c "
SELECT product_id, name FROM products WHERE vendor_id = '<r2 vendor id>' LIMIT 5;"
```

Write these on a sticky note, **not in a file in the repository**: restaurant and product ids are dataset content and must not be committed. They stay valid after every reset, because bootstrap puts the same restaurants in the same regions each time.

| You need                                               | Used in |
| ------------------------------------------------------ | ------- |
| `r1` cell and vendor id                                | 2.4–2.5 |
| a dish name that `r1` restaurant sells (from its menu) | 2.4     |
| `r2` cell and vendor id                                | 2.6     |
| one product id of the `r2` restaurant                  | 2.6     |

### 1.8 Open the tabs and start the pre-roll

Screen:

- Record at 1920×1080. Set the browser zoom to 110–125% so tables are readable in the video.
- Turn off notifications. Close every other window.
- Open three tabs, in this order:
  1. **diagram:** Figure 1 of the Phase 2 document, or the diagram in `docs/architecture.md` Section 1 rendered on GitHub;
  2. **web UI:** `http://localhost:5173`;
  3. **results:** the evaluation table or chart from the report (failover time, drain time, lost and duplicate orders).

Pre-roll, a few minutes before you press record:

1. In the web UI tab, open **Ops**.
2. Fill in **from day** `14`, **speed** `1000`, **seed** `1` and **duplicate rate** `0.05`. Press **Start**.
3. Watch the header clock. As soon as it passes **10:00**, type `100` under **change speed while running** and press **Set speed**. Do not stay at 1000x longer.
4. On the playback panel, watch **dispatched up to**: the simulated moment of the last order playback has really sent. At 1000x it falls behind the clock, because the engine cannot send orders that fast. At 100x it catches up. Wait until it shows **day 14** and a time within about a minute of the header clock.
5. Open **HQ**. Start recording.

Step 4 matters. The clock moves with wall time whether or not the orders have been sent, and every screen asks for the clock's day. If the clock is a day ahead of what was sent, the Region view asks for a day with no orders yet: the summary shows 0 orders and the kitchen boards stay empty, though nothing is wrong with the data. If **dispatched up to** still falls behind at 100x, set the speed to `50`.

At 100x a simulated minute passes every 0.6 seconds, so lunch, the busiest time of the day, lasts the whole video, and the rest of day 14 lasts about eight minutes. The same data, day, seed and duplicate rate send the same orders in every take. A screen can still differ a little between takes, because playback runs on wall-clock time.

> **Important: keep the whole take on one day (day 14).**
>
> Every screen uses the clock's day as "today": the kitchen boards, the region summary, the queries' default day, and the day each new order is placed on. An order shows on a kitchen board only while the clock is on the order's day. If the day changes during the take, the orders you placed earlier vanish from the boards and the summary starts again from zero, though nothing is wrong with the data.
>
> So set the speed so that day 14 outlasts the recording:
>
> | Speed | Real time from 10:00 to the end of day 14 | Fits a 5-minute take |
> | ----- | ----------------------------------------- | -------------------- |
> | 1000x | under 1 minute                            | no: pre-roll only    |
> | 100x  | about 8 minutes                           | yes                  |
> | 50x   | about 17 minutes                          | yes                  |
>
> Before you press record, check both: the header clock shows **day 14**, and **dispatched up to** on Ops shows **day 14**, within about a minute of the clock. If the day is about to change in the middle of a take, press **Pause** on Ops. The clock stops where it is and every screen stays on that day; faults, failovers and your own orders and status changes still work. Press **Resume** when you are done.

---

## Part 2: The five-minute run

| Step | Time      | Screen                    | What it proves                                            |
| ---- | --------- | ------------------------- | --------------------------------------------------------- |
| 2.1  | 0:00–0:30 | diagram, then HQ          | the design is running: partitioned and replicated         |
| 2.2  | 0:30–1:00 | Ops                       | real DHRD orders replayed, with duplicates; fault proxies |
| 2.3  | 1:00–1:45 | HQ queries                | distributed query processing and its cost                 |
| 2.4  | 1:45–2:15 | Customer                  | routing an order to its region; the nearby query          |
| 2.5  | 2:15–2:50 | Region `r1`, Customer     | read-your-writes; first writer wins                       |
| 2.6  | 2:50–3:50 | Ops, Customer, Region, HQ | a region cut off from HQ keeps working                    |
| 2.7  | 3:50–4:30 | Ops, HQ                   | automatic failover with epoch fencing                     |
| 2.8  | 4:30–5:00 | results, then Ops         | nothing lost, nothing duplicated                          |

Keep moving: each step has a few seconds of slack. If one runs long, shorten 2.3.

### 2.1 The design, live (0:00–0:30)

1. Start on the **diagram tab**. Point at HQ, the three regions with their standbys, the gateway, the coordinator and Toxiproxy on every database link.
2. Switch to the web UI, **HQ** tab, cluster table.
3. Point at the eight nodes and their roles, then the region rows: epoch, orders per second, standby lag, lag to HQ, outbox backlog.

Proves: Phase 2 Section 2.1 (architecture), Section 2.2 (each region owns a range of geohash cells and its own orders) and Section 2.3 (each primary streams to a standby; the outbox relay copies orders up to HQ).

### 2.2 Real orders flowing in (0:30–1:00)

1. Open **Ops**. Point at the clock, the speed (`100x`) and the counters: orders sent, acknowledged and **resent**. The resent orders are the 5% duplicates the simulator sends on purpose.
2. Scroll to **Links and faults**. Point at the link groups. Every database connection has its own Toxiproxy proxy, so the demo can break one link at a time.

Proves: the channel simulator replays the 1.99 million real Singapore orders in time order (Phase 2 Section 2.7) and sends some twice (Section 2.6). The fault layer is the one Section 2.1 describes.

### 2.3 Questions that span every region (1:00–1:45)

On **HQ**:

1. **Top dishes**: mode `live`, leave the days empty (today), press **Run**. Point at the meta box: three region nodes asked, rows transferred, time taken. Each region adds up its own orders and sends only one row per dish.
2. Change the mode to `hq` and press **Run** again. Now only HQ is asked. The meta box shows how fresh HQ's copy is: a little behind, but no load on the regions.
3. **Ingredient usage**: mode `live`, strategy `A`, press **Run**. Then strategy `B`, **Run**. Compare **rows transferred**. A joins next to the recipes in each region; B ships every order line to the router.

Proves: Section 2.5 (scatter-gather with partial aggregation, the live versus HQ trade-off, join strategies A, B and C) and Section 2.3 (HQ is eventually consistent).

#### Background: join strategies A, B and C

Read this before recording, so you can explain the comparison in step 3. The three strategies answer the same question, "how much of each ingredient was used?", with Phase 2 Table 11's three ways of running a distributed join.

The question joins two kinds of data that live in different places:

- **Order lines** are partitioned: each region holds only its own restaurants' orders.
- **Recipes** are replicated: HQ and every region hold the full copy.

For each order line, the amount used is the quantity × the product's multiplier × the recipe amount, summed per ingredient. The strategies differ only in where that join runs and what crosses the network.

- **A, co-located join.** Each region joins its own order lines with its own copy of the recipes, sums them, and sends the router one row per ingredient. The router adds up the three small results. Least data on the network, but it needs the recipes in every region. That is why Section 2.2 replicates the recipe tables.
- **B, ship the order lines.** Each region sends every raw order line to the router. The router fetches the recipes from HQ and does the whole join and sum itself. Most data on the network: rows transferred equals the number of order lines. It is the naive baseline.
- **C, semi-join.** Two rounds. First, each region sends only the list of dishes it sold. Then the router fetches those dishes' recipes from HQ and sends each region only the recipe rows it needs. Each region joins and sums locally, then sends back one row per ingredient. The network cost is in between, and recipes are needed only at HQ.

| Strategy | Where the join runs                  | Rows on the network     | Recipes needed in every region |
| -------- | ------------------------------------ | ----------------------- | ------------------------------ |
| A        | in each region                       | fewest                  | yes                            |
| B        | at the router                        | most (every order line) | no                             |
| C        | in each region, recipes sent from HQ | in between              | no                             |

All three give the same totals; only the cost differs. The meta box shows it as **rows transferred** and the time taken. The gap between A and B is the measured benefit of replicating the recipes.

The strategy box is only active in `live` mode, and C is the default. In `hq` mode, HQ reads its own copy of all orders, so there is no distributed join to choose.

### 2.4 A customer orders (1:45–2:15)

On **Customer**:

1. Type the `r1` cell from your note into **my geohash cell**, then press **Search**.
2. Press **Open menu** on your `r1` restaurant. Enter `1` next to a product that shows as available, then press **Place order**.
3. A green `201` names the order id and region `r1`. The gateway found the region in the shard directory, and the order, its stock changes and its outbox event were written there in one transaction.
4. Under **Find a dish nearby**, type the dish name from your note. Press **Search dishes**, then **Nearby** on the first dish. Point at the meta box: only the regions owning your cell and its eight neighbours were asked, usually one or two.

A red `409 out_of_stock` instead of `201` is also a correct answer: stock is tracked from real recipes. Pick another product and press **New order**.

Proves: Section 2.2 (routing by geohash), Section 2.3 (the order transaction) and Section 2.5 (the nearby query with partition pruning).

### 2.5 The kitchen (2:15–2:50)

1. Open **Region**, pick `r1`, type your `r1` vendor id and press **Open**.
2. Find your order on the kitchen board. Under **change to**, press `accepted`, then `preparing`.
3. Switch to **Customer**. At the top, **My order history** already shows `preparing` for your order: the customer reads from the region's primary.
4. Back on **Region**, press `received` on the same order. It answers `409`: the change lost to an earlier one. Order status only moves forward, and the first change wins.
5. Point at the **Stock** panel: counters on hand against their par level, which went down when you ordered.

Proves: Section 2.3 (read-your-writes) and Section 2.4 (first-writer-wins conflict resolution and the order state machine).

### 2.6 Cut a region off from head office (2:50–3:50)

This is test T2 (Phase 2 Table 9), done by hand.

> **Important: use the `r2` restaurant from your note (1.7), and only that one, for the whole step.**
>
> The vendor id you open on **Customer** (step 1), the product id you type (step 3) and the vendor id you open on **Region** (step 4) must all match the `r2` row on your note:
>
> - the **vendor id** is the `r2` vendor from the first query in 1.7, and its **cell** is the one you type as **my geohash cell**;
> - the **product id** comes from the second query in 1.7, run with **that same** vendor id. A product of another restaurant is parked anyway, but `r2` refuses it as `unknown_product` after the heal, and it never reaches a kitchen board;
> - on **Region**, open that same vendor id with region `r2`. Each kitchen board shows only its own restaurant's orders.
>
> When the search lists several restaurants in the cell, press **Open menu** on the row whose vendor id matches your note, not just the first row. After the heal, the order shows on that kitchen board as `received`, as long as the clock is still on the day it was placed (see the note before Part 2).

1. **Customer**, before the cut: type the `r2` cell, leave the cuisine box empty, press **Search**, then **Open menu** on your `r2` restaurant. The menu loads normally. Open it now: once `r2` is cut off, the restaurant search for its cell answers `503` too, and there would be no **Open menu** button to press. Check that your product's **available** column says `yes`. If it says `no`, open the restaurant on **Region** (`r2`), press **Restock to par**, and check again. Do it now: once the cut starts, this menu answers `503` and no longer shows whether the product is available.
2. **Ops** → **Links and faults**. Pick the group `link:r2<->hq`, the fault `cut`, and press **Inject**.
3. Back on **Customer**: within 5 seconds the open menu refreshes into an amber `503` that names region `r2`, because the gateway at HQ cannot reach it. In the **product id** and **quantity** boxes that appear under it, type your `r2` product id and `1`. It must be a product of **this** restaurant: another restaurant's product is parked all the same, but `r2` refuses it as `unknown_product` once the link is healed. Press **Place order**. An amber `202`: the order is parked in HQ's holding queue, not lost. **My order history** at the top shows it as `parked`, next to your `r1` order from 2.4.
4. **Region**: pick `r2`, open the **same** `r2` vendor. Every panel answers (summary, kitchen board, menu, stock) with no `503`, while the Customer view's menu for the same restaurant does answer `503`. This view talks to the region's own edge API, not to the gateway at HQ, so the restaurant keeps working while cut off. The parked order is not on the kitchen board yet: it waits at HQ until the link is healed.
5. **HQ**: run **Top dishes** in `live` mode. The meta box lists `r2` under **missing regions**: the query answers with what it has. In the cluster table, `r2`'s epoch is still the same, because a cut-off region is not failed over. Point at its holding queue.
6. **Ops**: press **Heal all**.
7. **Customer**: in **My order history**, press **Ask again (same order id)** on the parked row. The order has now been delivered to `r2`: the row changes from `parked` to its live status, with an order id, and it is still one row. Sending the same id again can never make a second order.

   A parked order is checked against stock only when it reaches `r2`, after the heal. If playback used up the ingredients in the meantime, the row turns `refused` (`out_of_stock`) instead. That is a correct answer, given once, but it is not the scene you want: redo the take, and check **available** again before the cut (step 1).

Proves: Section 2.4 (no failover when a region is only partitioned; durable holding queue; outbox drains after the heal), Section 2.3 (the CAP choice: the region stays available, HQ's view goes stale) and Section 2.6 (idempotent retry).

### 2.7 Lose a primary under load (3:50–4:30)

This is test T1, done by hand.

1. **Ops** → **Links and faults**. Pick `node:r1-primary`, fault `cut`, **Inject**. Every link into `r1`'s primary is now closed.
2. Switch to **HQ** straight away and watch the cluster table, which refreshes every two seconds:
   - `r1-primary` turns `suspect`, then `down`;
   - `r1-standby` becomes the primary;
   - `r1`'s epoch goes up by one;
   - a `failover` row appears under **Cluster events**;
   - `r1`'s orders per second come back.

Leave the fault on until the end of the video.

Proves: Section 2.4 (heartbeat detection, automatic promotion, epoch-based fencing: the old primary would refuse any write with the old epoch).

### 2.8 The results (4:30–5:00)

1. Switch to the **results tab**. Point at the measured numbers from the report's evaluation: failover time, drain time after a partition, and lost and duplicate orders.
2. Back on **Ops**, point at the live counters one last time: thousands of real orders handled during a partition and a failover.

Proves: Phase 2 Section 4 (Metrics 3 and 4, and reconciliation time after a partition).

Stop recording.

---

## If something goes wrong while recording

| What you see                                              | What to do                                                                                                                                                                                                                           |
| --------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| red `403` naming `ROS_SIM_CONTROL_ALLOWED_ORIGINS` on Ops | the page is not open at `http://localhost:5173`; reopen it at that address                                                                                                                                                           |
| red "the service did not answer"                          | a service stopped; read `runs/services/<name>.log`, then `uv run rosctl up <name>`                                                                                                                                                   |
| `409 out_of_stock` on every product of a restaurant       | **Region** → open the restaurant → **Restock to par**, or use another restaurant from your note                                                                                                                                      |
| the kitchen board is empty, or the summary shows 0 orders | the clock has run ahead of the orders sent: on Ops, compare **dispatched up to** with the clock and lower the speed until they match (1.8, step 4); also check the order's day is the clock's day, and the status filters are ticked |
| `409 fault_exists` on **Inject**                          | the fault is already on; carry on                                                                                                                                                                                                    |
| **Start** answers `409 invalid_state`                     | a run is still live: **Stop** it first                                                                                                                                                                                               |
| a failover does not happen in 2.7                         | `r1` had no standby: the take did not start from a reset; do 1.4 again                                                                                                                                                               |

Any take can be redone: stop recording, then do 1.4, 1.5, 1.6 (reload the page) and 1.8 again.

## After recording

1. On **Ops**, press **Stop** and **Heal all**.
2. Stop everything:

   ```bash
   uv run rosctl down                     # stops the services started by rosctl up
   # then Ctrl+C in terminal 2 (rosctl control) and terminal 3 (npm run dev)
   ```

For the submission zip, take the code from git so no dataset file or run log goes in:

```bash
git archive --format=zip -o ~/restaurantos-code.zip HEAD
```

`data/`, `runs/` and `infra/generated/` are ignored by git, so `git archive` leaves them out.
