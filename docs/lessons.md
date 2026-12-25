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

Two load-test runs were executed:

| Run | BEFORE (mean) | DURING (mean) | Delta |
|---|---|---|---|
| 1 | 1.82 ms | 1.42 ms | -0.41 ms (-22.4%) |
| 2 | 1.34 ms | 1.48 ms | +0.14 ms (+10.1%) |

- Run 1 showed no contention (system under light load, report completed
  in ~9 ms).
- Run 2 showed the expected HTAP contention: app-query latency rose ~10%
  while the heavy report (joins + CTEs + window functions across all 5
  tables) ran concurrently.
- The heavy report scanned only 5 customers worth of data, so even a
  "heavy" query was fast — but the trend (during > before) is the point.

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

- **Phase 2 — Modeling (DuckDB star schema):** The OLTP schema is
  normalized and row-oriented; the warehouse must be denormalized
  (star schema) and column-oriented (DuckDB) so the same report runs
  faster and app latency is unaffected. Surrogate keys and SCD Type 2 on
  `dim_customer` teach slowly-changing-dimension tracking.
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

*Updated after each phase. One phase per session, one commit per phase.*
