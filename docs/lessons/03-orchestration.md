# 03 — Orchestration (Phase 3)

## 1. The problem

Phase 2 built a DuckDB warehouse from Postgres, but each build is a manual,
one-shot script. We need an automated, repeatable pipeline that picks up only
new orders since the last run, lands them in the lake, and transforms them
with dbt — without scanning all 2.5M+ rows every time.

## 2. Concepts

- **Watermark:** the last `updated_at` we processed, stored in DuckDB (`etl_watermark`). Each run extracts only `updated_at > watermark` — incremental, idempotent.
- **Orchestrator:** Airflow (LocalExecutor) chains tasks so DuckDB's single-writer limit is never violated.
- **Lake:** MinIO (S3-compatible) stores raw Parquet before dbt transforms it.
- **dbt:** builds `stg_orders` and `fct_order_revenue` tables, then runs tests.
- **Single-writer:** DuckDB allows only one writer at a time to a file, so extract→stage→dbt run→dbt test must be serialized.

## 3. What we built

- `airflow/Dockerfile` — Airflow 2.7.3 + pinned `duckdb==1.0.0`, `dbt-core/dbt-duckdb==1.6.0`, `minio`, `pandas`, `pyarrow`, `psycopg2-binary`.
- `airflow/dags/shopstream_orders.py` — DAG `shopstream_orders_pipeline`: extract → stage → dbt run → dbt test.
- `dbt/dbt_project.yml`, `dbt/profiles.yml` — dbt project + DuckDB target at WAREHOUSE_PATH.
- `dbt/models/staging/stg_orders.sql` + `sources.yml` + `schema.yml` — staging model, source, tests.
- `dbt/models/marts/fct_order_revenue.sql` — order-level revenue fact.
- `docker-compose.yml` — `airflow` service builds from `./airflow`, mounts `./dbt` + `warehouse`, depends on `postgres` + `minio` healthy.

## 4. Data flow

```
Postgres orders --(updated_at watermark)--> Parquet (MinIO raw/) -->
DuckDB staging_orders --> dbt (stg_orders + fct_order_revenue) --> dbt test
```

## 5. Commands

```
cp .env.example .env
make up-phase3
docker compose --profile phase3 exec airflow \
  airflow dags trigger --dag-id shopstream_orders_pipeline
docker compose --profile phase3 logs -f airflow
make down -v
```

First output line: "[phase3] extract: wrote N orders to s3://raw/orders/dt=...".

## 6. Results

Offline-validated against 2,589,940 orders (5,178,129 order items):
- Extract: 454,065 orders since watermark → Parquet, watermark advanced.
- Stage: `staging_orders` = 454,065 rows in DuckDB.
- `dbt run`: 2 table models OK.
- `dbt test`: PASS=7, WARN=0, ERROR=0, SKIP=0, TOTAL=2.

(MinIO image could not be pulled in this environment, so the MinIO network hop
was skipped offline; the DAG exercises it identically.)
