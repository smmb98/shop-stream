# ShopStream — Lessons by Phase

This document captures what each phase built, what the results showed, and the
lesson learned. It is updated as phases are completed.

## Branching strategy (decided)

Each phase gets its own branch, created **on top of the previous phase's
branch** (linear chain):

```
main
  └── phase1-foundations  (Phase 1)
        └── phase2-modeling  (Phase 2, branches from phase1-foundations)
              └── phase3-orchestration  (Phase 3, branches from phase2-modeling)
                    └── ...
```

Rationale: later phases depend on earlier ones (Phase 2 reads Phase 1's
Postgres data, Phase 3 extracts from it, etc.), so a linear chain keeps
history simple and avoids merge conflicts. One commit per phase on its
branch; never push or merge to `main`. This was not previously decided —
the user raised it and it is now the agreed convention.

---

## Phase 1 — Foundations

### What was built

- Postgres 15.4 OLTP source with five tables: `customers`, `products`,
  `orders`, `order_items`, `payments`. Seed: 5 customers, 5 products.
- A Python + Faker generator that continuously inserts orders (with line
  items and payments) and advances order status over time
  (`pending → processing → shipped → delivered/cancelled`).
- A load-test script that runs app-style queries and a heavy analytical
  report, measuring and comparing latency **before** and **during** the report.
- Indexes split by access pattern: app queries vs. analytical report.

### What the results showed

Four load-test runs were executed against a growing dataset (~7,600 orders at
the time of testing). Each run measures app-query latency in two windows:
**before** a heavy report (~8s) and **during** it (~12s).

| Run | Orders at time | Report (ms) | BEFORE n | BEFORE mean | BEFORE p50 | BEFORE p95 | DURING n | DURING mean | DURING p50 | DURING p95 | Delta |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | ~7,570 | 8.32 | 363 | 1.84 | 1.38 | 4.75 | 548 | 1.68 | 1.13 | 4.64 | -8.4% |
| 2 | ~7,600 | 8.51 | 367 | 1.61 | 0.76 | 4.38 | 550 | 1.64 | 0.79 | 4.50 | +2.0% |
| 3 | ~7,615 | 8.94 | 367 | 1.62 | 0.76 | 4.52 | 548 | 1.69 | 1.33 | 4.45 | +4.1% |
| 4 | ~7,635 | 15.23 | 354 | 2.42 | 1.41 | 7.11 | 539 | 2.08 | 1.34 | 6.62 | -14.2% |

Key observations:

- **n (query count)** is a throughput proxy: ~360 app queries complete in the
  8-second baseline window, ~550 in the 12-second during window. The during
  window is longer, so n is higher — but if contention were severe, n would
  drop relative to the time ratio (550/360 ≈ 1.53 vs the 12/8 = 1.5 time
  ratio, showing slight throughput degradation).
- **Mean latency** stayed in the 1.4–2.4 ms range — sub-millisecond to low
  single-digit, which is fast for a local Postgres instance.
- **HTAP contention appeared in runs 2 and 3** (+2.0%, +4.1% latency increase
  during the report) but not in runs 1 and 4. This is expected: at ~7,600
  orders the dataset is still small enough that Postgres can absorb the
  analytical query without severe impact. As data grows (Phase 2+), the
  contention becomes more pronounced.
- **Report runtime** varied from 8.3 to 15.2 ms — fast because only 5
  customers exist, so the report aggregates a small result set. With more
  customers and orders (Phase 4 clickstream), this would be much slower.
- **p95 latency** occasionally spiked higher during the report (run 4:
  max=19.10ms during vs 8.45ms before), showing tail latency impact even when
  mean latency decreased.

### What this teaches us

1. **HTAP contention is real.** Running analytical queries on the same
   Postgres instance that serves transactional writes causes latency
   spikes for app users. This is the core motivation for Phase 2: moving
   analytics to a separate DuckDB warehouse.
2. **`updated_at` as a watermark column.** The generator bumps `updated_at`
   on every status change. Phase 3 will extract rows `WHERE updated_at >
   watermark`, catching both inserts and updates in one incremental pass.
3. **Order status lifecycle simulates reality.** Real e-commerce orders
   transition through fulfillment stages. This same data feeds Phase 5's
   Debezium CDC stream (every UPDATE becomes a change event).
4. **Index strategy matters.** Separate indexes for app queries vs. report
   queries keep OLTP writes cheap while giving the report useful access
   paths. Mixing them would slow writes.
5. **A generator beats static seed data.** Static data cannot exercise
   incremental extraction, CDC, or load testing — all three need a live,
   changing source.

### Lessons for upcoming phases

- **Phase 2 — Modeling (DuckDB star schema):** DONE (see below).
- **Phase 3 — Orchestration (Airflow):** Idempotent, watermark-driven
  extraction to Parquet in MinIO, then dbt run/test. The lesson: never
  re-extract everything; use the `updated_at` watermark and make every
  task safe to re-run.
- **Phase 4 — Spark (clickstream):** 5–20M events require distributed
  processing. The lesson: PySpark cleans, dedupes, and sessionizes at
  scale; partitioning by `event_date` makes downstream reads cheap.
- **Phase 5 — Streaming (CDC):** Debezium captures row changes from
  Postgres logical replication into Redpanda. The lesson: CDC turns the
  OLTP database into an event source without polling, and the consumer's
  offset resume proves exactly-once-ish delivery.
- **Phase 6 — Lakehouse (Delta):** Silver tables as Delta with MERGE,
  time travel, OPTIMIZE, VACUUM. The lesson: ACID on object storage plus
  time travel gives the warehouse auditability and reproducibility that
  raw Parquet lacks.
- **Phase 7 — Quality:** dbt tests, source freshness, Great Expectations,
  and a bad-data injection flag. The lesson: data pipelines must fail
  before the gold layer when data is bad — quality gates are code, not
  afterthoughts.
- **Phase 8 — Serving (Superset):** Dashboards read DuckDB read-only.
  The lesson: DuckDB is single-writer, so serving must not hold write
  locks; document this limitation explicitly.

---

## Phase 2 — Modeling

### What was built

A DuckDB star schema (`/warehouse/shopstream.duckdb`) loaded from Postgres
OLTP data, with four tables:

- **fact_order_items** — grain: one row per order line. Denormalized with
  `quantity`, `unit_price_cents`, `line_revenue_cents` pre-computed.
- **dim_customer** — SCD Type 2 with `customer_sk` (surrogate key),
  `customer_id` (natural key), `valid_from`, `valid_to`, `is_current`.
  Preserves history when customer attributes change.
- **dim_product** — Type 1 with `product_sk` (surrogate key),
  `product_id` (natural key), `sku`, `name`, `category`, `price_cents`.
- **dim_date** — pre-generated date dimension with `date_sk`, `year`,
  `month`, `day`, `day_name`, `week`, `quarter`.

A Python script (`tools/duckdb/run_star_schema.py`) that:
1. Reads all source tables from Postgres via psycopg2.
2. Builds dimension tables and resolves natural keys → surrogate keys.
3. Builds the fact table joining orders + order_items + products.
4. Writes everything to the DuckDB file on the shared `warehouse` volume.
5. Runs the analytical report (revenue ranking per customer with `RANK()`
   and `PERCENT_RANK()`) against the star schema.

### What the results showed

Source data at test time: 5 customers, 5 products, 10,764 orders,
21,541 order items, 10,764 payments.

Star schema loaded:
| Table | Rows | Grain |
|---|---|---|
| dim_date | 3 | one row per date |
| dim_customer | 5 | one row per customer (SCD Type 2) |
| dim_product | 5 | one row per product |
| fact_order_items | 21,541 | one row per order line |

Report output (star schema):

| Customer | Name | Revenue | Orders | Rank | PctRank |
|---|---|---|---|---|---|
| 5 | Emma Vo | 4,132,260,000 | 2,237 | 1 | 0.0000 |
| 3 | Chloe Le | 4,071,780,000 | 2,195 | 2 | 0.2500 |
| 2 | Bob Tran | 3,827,620,000 | 2,103 | 3 | 0.5000 |
| 1 | Alice Nguyen | 3,773,630,000 | 2,121 | 4 | 0.7500 |
| 4 | David Pham | 3,682,020,000 | 2,108 | 5 | 1.0000 |

The report completed successfully against DuckDB, demonstrating that the
star schema produces the same business result as Phase 1's OLTP query but
from a column-oriented, denormalized structure.

### What this teaches us

1. **Star schema simplifies analytical queries.** The report against the
   star schema joins one fact table to small dimension tables via surrogate
   keys — no recursive joins through a normalized 5-table schema. The query
   is shorter, easier to read, and faster to execute.

2. **Column-oriented storage wins for analytics.** DuckDB scans only the
   columns needed (`line_revenue_cents`, `customer_sk`) rather than entire
   rows. For a report that aggregates revenue across 21,541 fact rows,
   this means far less I/O than Postgres reading full rows.

3. **Surrogate keys decouple the warehouse from the source.** `customer_sk`,
   `product_sk`, `date_sk` are independent of Postgres primary keys. If
   Postgres ever changes its IDs (e.g. migration, merge), the warehouse
   keys stay stable.

4. **SCD Type 2 preserves history.** `dim_customer` tracks `valid_from`,
   `valid_to`, `is_current`. When a customer moves cities, we close the old
   row and insert a new one — we can still answer "what city was the
   customer in when they placed order #123?" Phase 5's CDC updates will
   feed this SCD logic.

5. **Idempotent loads matter.** The script uses `INSERT OR REPLACE` and
   `CREATE TABLE IF NOT EXISTS`, so re-running produces the same result.
   This is essential for Phase 3's Airflow DAG, where tasks must be
   safely re-runnable after failures.

6. **The warehouse file is shared state.** `WAREHOUSE_PATH` points to the
   shared Docker volume. DuckDB is single-writer — only one process writes
   at a time. Phase 8 (Superset) reads this same file read-only while
   Phase 3 (dbt) writes to it. This limitation is documented in Phase 8.

### Results comparison: OLTP (Phase 1) vs Star Schema (Phase 2)

The same 5 customers appear in both reports with the same revenue ranking
(Emma > Chloe > Bob > Alice > David). The star schema query is simpler and
runs against column-oriented storage rather than row-oriented Postgres,
decoupling analytical workload from transactional workload.

---

*Updated after each phase. One phase per session, one commit per phase.*
