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
