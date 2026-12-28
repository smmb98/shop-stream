# Phase 2 — Modeling (DuckDB star schema)

## What was built

A DuckDB 1.0.0 data warehouse holding a star schema extracted from the Phase 1
Postgres OLTP source. The warehouse file lives at
`WAREHOUSE_PATH=/warehouse/shopstream.duckdb` on the shared Docker volume so
later phases can read the same file.

Star schema design:

| Table | Grain | Key type | Notes |
|---|---|---|---|
| `fact_order_items` | one row per order line | surrogate `fact_order_item_id` | central fact; line_revenue_cents precomputed |
| `dim_customer` | one row per customer version | surrogate `customer_sk` | SCD Type 2 (valid_from, valid_to, is_current) |
| `dim_product` | one row per product | surrogate `product_sk` | Type 1 (overwrite on change) |
| `dim_date` | one row per date | surrogate `date_sk` | pre-generated date dimension |

Files:
- `tools/duckdb/run_star_schema.py` — reads Postgres source tables, builds all
  four tables, loads them idempotently (`INSERT OR REPLACE`), verifies row
  counts, then runs the analytical report against the star schema and prints
  results.
- `tools/duckdb/Dockerfile` — `python:3.11-slim` + `duckdb==1.0.0` +
  `psycopg2-binary==2.9.9`; runs the script once and exits.
- `tools/duckdb/requirements.txt` — pinned versions.
- `docker-compose.yml` — `duckdb` service, profile `phase2`, mounts the shared
  `warehouse` volume; depends on `postgres` healthy.

Why a star schema instead of querying Postgres directly:
- Postgres is row-oriented OLTP; the heavy report (joins across all 5 tables +
  window functions) competes with app queries — the HTAP contention shown in
  Phase 1.
- DuckDB is column-oriented OLAP; scanning one column (e.g. revenue) doesn't
  touch unrelated columns, so the report runs faster and offloads the OLTP DB.
- Denormalized fact + dimensions means the report is a simple join of one fact
  table to small dimension tables.

Surrogate keys (`customer_sk`, `product_sk`, `date_sk`) are independent of
Postgres primary keys, which is standard warehousing practice and lets the
dimension keys remain stable even if source keys change.

## How to run it

```bash
# 1. Create .env from the committed template
cp .env.example .env

# 2. Start Phase 2 only (postgres + duckdb)
docker compose --profile phase2 up -d

# 3. Watch the star schema build + report (exits when done)
docker compose --profile phase2 logs -f duckdb
# or: docker compose --profile phase2 run --rm duckdb

# 4. Teardown + wipe volumes (clean slate)
docker compose down -v
# alias: docker compose down -v --remove-orphans
```

Startup order: `duckdb` has no `depends_on` in compose because the Python
script itself retries until Postgres is ready (`connect_postgres` loop). The
`warehouse` volume is shared read-write so Phase 2 can write the DuckDB file.

## How to verify it

Run these after `docker compose --profile phase2 up -d`:

```bash
# A. Star schema tables exist and have rows
docker compose exec duckdb python -c "
import duckdb
con = duckdb.connect('/warehouse/shopstream.duckdb')
for t in ['dim_date','dim_customer','dim_product','fact_order_items']:
    print(t, con.execute(f'SELECT count(*) FROM {t}').fetchone()[0])
con.close()
"

# B. dim_customer is SCD Type 2 (one current row per customer, valid_to NULL)
docker compose exec duckdb python -c "
import duckdb
con = duckdb.connect('/warehouse/shopstream.duckdb')
print(con.execute(\"SELECT count(*), count(DISTINCT customer_id), count(*) FILTER (WHERE is_current) FROM dim_customer\").fetchall())
con.close()
"

# C. fact_order_items grain = one row per order line
docker compose exec duckdb python -c "
import duckdb
con = duckdb.connect('/warehouse/shopstream.duckdb')
print(con.execute('SELECT count(*), count(DISTINCT order_item_id) FROM fact_order_items').fetchall())
con.close()
"

# D. Report output printed (customer revenue ranking with RANK/PERCENT_RANK)
docker compose --profile phase2 logs duckdb | tail -30

# E. Compare with Phase 1 OLTP report (same logic, different source)
# Phase 1 report ran on Postgres normalized tables; Phase 2 report runs on the
# star schema. Both should return the same top customers by revenue.
```

Expected: `dim_customer` row count ≥ distinct `customer_id` (SCD Type 2 allows
multiple versions), `is_current` count = distinct customers, and
`fact_order_items` row count = distinct `order_item_id` (one row per line).

## 5 questions you should be able to answer about Phase 2

1. **Why are surrogate keys used instead of Postgres primary keys?**
   Surrogate keys (`customer_sk`, `product_sk`, `date_sk`) are independent of
   source keys, so they stay stable if source keys change and are required for
   SCD Type 2 (multiple rows per natural key in `dim_customer`).

2. **What is dim_customer as SCD Type 2, and why does it matter?**
   SCD Type 2 keeps history: when a customer attribute changes, the old row is
   closed (`valid_to` set, `is_current=FALSE`) and a new row inserted
   (`valid_from` now, `is_current=TRUE`). This lets you answer "what city was
   the customer in when they placed this order?" even after they move.

3. **How does the star-schema report differ from the Phase 1 OLTP report?**
   Same business logic (customer revenue ranking with `RANK`/`PERCENT_RANK`),
   but the Phase 2 query joins `fact_order_items` to pre-built dimensions via
   surrogate keys instead of joining five normalized OLTP tables. Simpler,
   faster, and it runs on DuckDB, offloading Postgres.

4. **Why is the load script idempotent (`INSERT OR REPLACE`)?**
   So the script (and later Phase 3 Airflow tasks) can be re-run or backfilled
   safely without duplicating rows or breaking on repeated execution.

5. **What is the DuckDB single-writer limitation, and why is it noted here?**
   DuckDB allows only one writer at a time to a file. Phase 2 writes the
   warehouse file; Phase 8 (Superset) reads it read-only. They must not write
   concurrently, which is why the `superset` service mounts the volume `:ro`
   and the limitation is documented in Phase 8.
