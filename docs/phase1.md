# Phase 1 — Foundations

## What was built

A local OLTP e-commerce source on Postgres 15.4 plus two sidecar containers:

1. **`postgres`** (`postgres:15.4`) — runs `generator/sql/01-schema.sql` at startup
   (via `/docker-entrypoint-initdb.d/`), creating five tables:
   `customers`, `products`, `orders`, `order_items`, `payments`. Seed data:
   5 customers and 5 products. Indexes support both app-style queries and the
   heavy analytical report; `orders.updated_at` is the CDC/watermark column
   used by Phase 3.
2. **`generator`** (`python:3.11-slim` + `psycopg2-binary==2.9.9`,
   `faker==21.0.0`) — loops forever. Every cycle (`GEN_INTERVAL_SECONDS`) it
   inserts `GEN_ORDERS_PER_CYCLE` new orders, each with 1–3 order_items and a
   payment. Every `GEN_STATUS_UPDATE_CYCLES` cycles it sweeps existing orders
   forward one status step (`pending → processing → shipped → delivered /
   cancelled`) and bumps `updated_at`.
3. **`loadtest`** (`python:3.11-slim` + `psycopg2-binary==2.9.9`) — runs once
   and exits. Measures app-query latency (mean/p50/p95) in two windows:
   **before** a heavy analytical report, and **during** it. The report uses
   joins across all 5 tables, CTEs, and window functions (`RANK`,
   `PERCENT_RANK`) to rank customers by revenue. The delta demonstrates HTAP
   contention.

Files added:
- `.env.example`, `Makefile`, `docker-compose.yml`, `README.md`
- `generator/Dockerfile`, `generator/requirements.txt`, `generator/main.py`,
  `generator/sql/01-schema.sql`
- `loadtest/Dockerfile`, `loadtest/requirements.txt`, `loadtest/loadtest.py`
- `docs/phase1.md` (this file)

## How to run it

```bash
# 1. Create .env from the committed template (never commit .env)
cp .env.example .env

# 2. Start Phase 1 only (postgres, generator, loadtest)
docker compose --profile phase1 up -d

# 3. Watch the generator insert orders and update statuses
docker compose --profile phase1 logs -f generator

# 4. Run the load test (prints before/during latency)
docker compose --profile phase1 logs -f loadtest
# or: docker compose --profile phase1 run --rm loadtest

# 5. Teardown + wipe all volumes (clean slate)
docker compose --profile phase1 down
# alias: docker compose down -v --remove-orphans
```

Startup order is enforced by `depends_on: condition: service_healthy` on
`postgres` (healthcheck = `pg_isready`).

## How to verify it

Run these commands after `docker compose --profile phase1 up -d` (all use `localhost:5432`):

```bash
# A. Schema loaded & seed data present
PGPASSWORD=shopstream psql -h localhost -U shopstream -d oltp -c "\dt"
PGPASSWORD=shopstream psql -h localhost -U shopstream -d oltp -c "SELECT count(*) FROM customers; SELECT count(*) FROM products;"

# B. Generator is inserting (row counts grow over time)
PGPASSWORD=shopstream psql -h localhost -U shopstream -d oltp -c "SELECT count(*) FROM orders; SELECT status, count(*) FROM orders GROUP BY status;"
# Wait ~15s, run again: orders count should be higher and status mix shifted.

# C. updated_at is changing (the Phase 3 watermark column)
PGPASSWORD=shopstream psql -h localhost -U shopstream -d oltp -c "SELECT order_id, status, updated_at FROM orders ORDER BY updated_at DESC LIMIT 5;"

# D. Load test prints before/during latency
docker compose --profile phase1 run --rm loadtest
# Expected: mean/p50/p95 printed for BEFORE and DURING windows, plus a delta.

# E. Containers healthy
docker compose --profile phase1 ps
# All three should show "healthy" or "Exit 0" (loadtest runs once and exits).

# F. Clean slate
docker compose --profile phase1 down -v   # removes containers and volumes (pgdata wiped)
```

## 5 questions you should be able to answer about Phase 1

1. **Why is `orders.updated_at` the column Phase 3's incremental extract will use?**
   Because the generator bumps `updated_at` on every status change, so an
   extract of `WHERE updated_at > watermark` catches both new orders and
   status updates on existing orders.

2. **What did the load test show: latency before vs during the report, and why?**
   Mean/p50/p95 app-query latency is higher DURING the report than BEFORE,
   because the heavy report (joins + window functions across all 5 tables)
   competes for Postgres I/O/CPU with the small app queries — HTAP contention.

3. **What real-world pattern does the generator's status-update loop simulate?**
   Order fulfillment: an order moves through `pending → processing → shipped →
   delivered / cancelled` over time, with `updated_at` reflecting the last
   status change (exactly what Debezium CDC will capture in Phase 5).

4. **Which indexes support the app queries vs. the heavy report, and why separate them?**
   App queries use `idx_orders_customer`, `idx_orders_status`, and
   `idx_order_items_order` (point lookups / small aggregations). The report
   benefits from `idx_order_items_product` and `idx_payments_created` (join
   and aggregate columns). Separating them keeps OLTP writes cheap while the
   report still has useful access paths.

5. **What happens to all generated data after `docker compose down -v`?**
   It is wiped: `down -v` removes the `pgdata` volume, so Postgres data is
   lost. Run `docker compose --profile phase1 up -d` again to start from a clean seed.

## Verification notes

Static checks performed before running (no Docker daemon available in this
environment):
- `python -m py_compile generator/main.py loadtest/loadtest.py` — passes.
- `docker compose config` — requires a running Docker daemon; validate after
  starting Docker Desktop.

When Docker is available, run the "How to verify it" section above. If the
generator cannot connect, confirm `postgres` is healthy first
(`docker compose --profile phase1 ps`).
