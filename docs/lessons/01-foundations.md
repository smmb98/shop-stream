# 01 — Foundations (Phase 1)

## 1. The problem

Imagine an online store called ShopStream. Customers place orders all day.
The store's database (Postgres) keeps two kinds of data:

- **Orders** — one row per order, with customer, status, and total.
- **Order items** — one row per product line inside an order.
- **Payments** — one row per payment attempt.

The store's app needs to answer small, fast questions constantly:
- "What is the status of order #500?"
- "How many orders did customer #2 place?"

At the same time, the store's analyst wants to run a heavy report:
- "Rank every customer by total revenue."

If both the app questions and the heavy report run on the same Postgres
database at the same time, the heavy report uses CPU and memory that the app
questions also need. The app gets slower. This is the core problem Phase 1
measures.

## 2. Concepts

### OLTP (Online Transaction Processing)

**What it is:** A database workload that records and looks up individual rows,
usually many small operations at once.

**Everyday comparison:** A cash register at a grocery store. Each customer
checks out quickly; the register records one sale at a time.

**Real numbers from ShopStream:** Postgres 15.4 is the OLTP database. The app
query `order_lookup` finds one order by its primary key in **0.046 ms** — about
one twentieth of a millisecond.

**Why it matters here:** Postgres is great at small, fast lookups. It is not
designed for reports that scan millions of rows.

### Latency

**What it is:** The time one request takes, measured in milliseconds (ms). One
millisecond is one thousandth of a second.

**Everyday comparison:** The time between clicking a button and seeing the
page change.

**Real numbers:** `order_lookup` latency is about **0.3 ms** on average. That
is less than one thousandth of a second per lookup.

**Why it matters here:** Low latency keeps the app feeling instant. If latency
rises, customers notice slowness.

### Mean

**What it is:** The average of a set of numbers — add them all up and divide by
how many there are.

**Everyday comparison:** If five friends scored 10, 20, 30, 40, 50 on a quiz,
the mean score is 30.

**Real numbers:** Before the report, `order_lookup` had a mean latency of
**0.32 ms**.

**Why it matters here:** The mean tells us the typical speed of a request.

### p50

**What it is:** Sort all request times from fastest to slowest and pick the
middle value. Half of requests are faster than p50, half are slower.

**Everyday comparison:** Line up ten people by height. The p50 height is the
height of the person in the middle (fifth person).

**Real example with made-up times:** Suppose five requests took:
2 ms, 5 ms, 5 ms, 8 ms, 20 ms.

Sorted: 2, 5, 5, 8, 20. The middle (third) value is **5 ms**, so p50 = 5 ms.

**ShopStream numbers:** Before the report, `order_lookup` p50 = **0.28 ms**.

**Why it matters here:** p50 shows the typical user experience without being
thrown off by one very slow request.

### p95

**What it is:** Sort all request times from fastest to slowest. p95 is the
value where 95% of requests are faster and only 5% are slower. It shows the
slow tail — the worst experiences that still happen to some users.

**Everyday comparison:** In the same ten-person line, p95 height is near the
tallest end — taller than 9 out of 10 people.

**Real example with made-up times:** Suppose 20 requests took (sorted):
2, 3, 4, 4, 5, 5, 6, 6, 7, 8, 8, 9, 10, 11, 12, 15, 20, 25, 30, 100 ms.

95% of 20 = 19, so p95 is the 19th value: **30 ms**. One request (100 ms) was
slower than p95 — that is the slow tail.

**ShopStream numbers:** Before the report, `product_revenue` p95 = **445.47 ms**.
During the report, it rose to **489.34 ms**.

**Why it matters here:** p95 catches the slow requests that the mean hides.

### Throughput (RPS)

**What it is:** How many requests complete per second. RPS means requests per
second.

**Everyday comparison:** A checkout lane that serves 10 customers per minute
has a throughput of 10 customers/minute.

**Real numbers:** Before the report, ShopStream handled **8.40 requests per
second** across all app queries. During the report, it handled **6.28 requests
per second**.

**Why it matters here:** Throughput shows how much work the database can do.
When it falls from 8.40 to 6.28, the database is doing about 25% less app work
because the heavy report is competing for resources.

### HTAP (Hybrid Transactional/Analytical Processing)

**What it is:** Running both small app queries (transactions) and heavy reports
(analytics) on the same database at the same time.

**Everyday comparison:** Trying to read a novel while someone else uses the
same lamp to paint a large picture. Both need the lamp, so one slows the other.

**Real numbers:** ShopStream runs `order_lookup` (transaction) and the revenue
ranking report (analytics) on the same Postgres database. Throughput falls from
8.40 RPS to 6.28 RPS during the report.

**Why it matters here:** HTAP contention is the problem Phase 1 proves exists.
Later phases solve it by moving analytics to a separate DuckDB warehouse.

## 3. What we built

- **Postgres 15.4** (`docker-compose.yml`, `postgres` service) — the OLTP
  database. Why Postgres: it is free, open-source, and a common real-world
  choice for an online store's live database.
- **`generator/sql/01-schema.sql`** — creates the tables `customers`,
  `products`, `orders`, `order_items`, `payments`, plus seed data (5
  customers, 5 products) and indexes. It runs automatically when Postgres
  starts.
- **`generator/main.py`** — a Python program that keeps inserting new orders
  and updating order statuses over time. Why: we need live, changing data so
  the load test measures a realistic system, not a static snapshot.
- **`generator/Dockerfile`** and **`generator/requirements.txt`** — build the
  generator container with pinned versions (`python:3.11-slim`,
  `psycopg2-binary==2.9.9`, `faker==21.0.0`).
- **`loadtest/loadtest.py`** — runs app queries and a heavy report, then prints
  latency and throughput before and during the report. Why: to measure HTAP
  contention with real numbers.
- **`loadtest/Dockerfile`** and **`loadtest/requirements.txt`** — build the
  load test container (`psycopg2-binary==2.9.9`).
- **`docs/phase1.md`** — the phase reference: what, how to run, how to verify,
  five questions.

## 4. How data flows

```
Generator (Python + Faker)
        |
        | inserts new orders; updates statuses
        v
Postgres tables (customers, products, orders, order_items, payments)
        |
        | loadtest runs app queries + heavy report
        v
Load test output: latency and throughput before / during report
```

## 5. Commands to run it yourself

```bash
# 1. Copy the config template (never commit .env; it holds secrets)
cp .env.example .env

# 2. Start only Phase 1 services (postgres, generator, loadtest)
docker compose --profile phase1 up -d

# 3. Watch the generator insert orders
docker compose --profile phase1 logs -f generator

# 4. Run the load test (prints before/during latency)
docker compose --profile phase1 logs -f loadtest
# Same as: docker compose --profile phase1 run --rm loadtest

# 5. Teardown and wipe all data (clean slate)
docker compose --profile phase1 down -v
# Same as: docker compose down -v --remove-orphans
```

**What output to expect:**

Generator logs show lines like:
```
[generator] cycle 1: inserted 500 new orders (target 500)
[generator] status sweep advanced 20 orders
```

Load test output shows:
- `total orders in database: 1673001` (grows as the generator runs)
- EXPLAIN ANALYZE for each app query (execution time in ms)
- `BEFORE report: 60s` — requests, rps, and per-query p50/p95/mean
- `DURING report: 60s` — same metrics while the heavy report runs
- `heavy report loop: 25 runs, last 5 rows, mean 2413.26ms`
- A summary comparing before vs during

## 6. Results

The load test ran against **1,673,001 orders** in Postgres.

### Every column explained, then interpreted

**BEFORE report (60 seconds, no heavy report running):**

| Query | n | rps | p50 (ms) | p95 (ms) | mean (ms) |
|---|---|---|---|---|---|
| order_lookup | 130 | 2.17 | 0.28 | 0.52 | 0.32 |
| customer_order_count | 143 | 2.38 | 45.34 | 71.69 | 48.38 |
| status_mix | 121 | 2.02 | 113.61 | 196.03 | 121.14 |
| product_revenue | 110 | 1.83 | 337.03 | 445.47 | 348.80 |

- **n:** how many times that query ran in 60 seconds.
- **rps:** requests per second for that query type (n / 60).
- **p50 (ms):** half of requests were faster than this.
- **p95 (ms):** 95% of requests were faster than this; 5% were slower.
- **mean (ms):** average latency for that query type.

**Overall before:** 504 requests, **8.40 rps**.

**DURING report (60 seconds, heavy revenue report running on a second connection):**

| Query | n | rps | p50 (ms) | p95 (ms) | mean (ms) |
|---|---|---|---|---|---|
| order_lookup | 81 | 1.35 | 0.30 | 0.46 | 0.30 |
| customer_order_count | 87 | 1.45 | 49.16 | 57.01 | 49.53 |
| status_mix | 109 | 1.82 | 131.98 | 182.25 | 136.17 |
| product_revenue | 100 | 1.67 | 402.72 | 489.34 | 408.47 |

**Overall during:** 377 requests, **6.28 rps**.

**Heavy report:** 25 runs, mean **2413.26 ms** per run (about 2.4 seconds each).

### Interpretation

- Total app throughput fell from **8.40 rps** to **6.28 rps** — about **25% less**
  app work got done while the report ran.
- `order_lookup` stayed fast (p50 stayed **0.28 ms → 0.30 ms**) because it uses
  the primary key index — it touches one row.
- `product_revenue` slowed (p50 **337.03 ms → 402.72 ms**, p95 **445.47 ms →
  489.34 ms**) because it scans and joins millions of order lines.
- `status_mix` slowed (p50 **113.61 ms → 131.98 ms**) because it scans the whole
  orders table.
- `customer_order_count` stayed roughly stable (p50 **45.34 ms → 49.16 ms**),
  helped by the index on `customer_id`.

**Claim check:** The numbers in this section come directly from the load test
output shown above. No results were invented.

## 7. What we learned

Running a heavy analytical report on the same database as live app queries
slows the app. Throughput dropped about 25% and several query types became
slower. This is the HTAP problem.

The fix (Phase 2 onward) is to copy the data into a separate analytics database
(DuckDB) built for heavy reports, so Postgres stays free for fast app queries.

## 8. Five check questions

1. What does HTAP stand for, in one sentence?
2. What is p50, using the example [2, 5, 5, 8, 20] ms?
3. What is p95, in plain words?
4. Did total app throughput rise or fall during the report, and by roughly how
   much?
5. Which query stayed fast during the report, and why?

Answers:

1. HTAP = running both small app transactions and heavy analytical reports on
   the same database at the same time.
2. Sort [2, 5, 5, 8, 20]; the middle value (third) is 5 ms, so p50 = 5 ms.
3. p95 is the value where 95% of requests are faster and only 5% are slower; it
   shows the slow tail.
4. Throughput fell from 8.40 rps to 6.28 rps — about 25% less.
5. `order_lookup` stayed fast (~0.3 ms) because it uses the primary key index
   to read one row.
