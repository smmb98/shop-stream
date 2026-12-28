# History

## Phase log

### Phase 1 — Foundations (complete)
- Committed on branch `phase1-foundations` (commit `686f0af`), merged to
  `phase2-modeling`.
- Postgres 15.4 OLTP source: `customers`, `products`, `orders`, `order_items`,
  `payments` tables (seed: 5 customers, 5 products). `orders.updated_at` is the
  CDC/watermark column for Phase 3.
- Python + Faker generator: inserts GEN_ORDERS_PER_CYCLE orders per cycle
  (1–3 order_items + payment each), status sweep every
  GEN_STATUS_UPDATE_CYCLES cycles advancing `pending → processing → shipped →
  delivered/cancelled` and bumping `updated_at`.
- Load test: app-style queries + heavy analytical report (joins, CTEs, window
  functions); prints latency/p50/p95/RPS BEFORE and DURING the report to show
  HTAP contention.
- Compose profiles: `phase1` starts postgres, generator, loadtest (~2 GB RAM).
- Verified end-to-end with `docker compose --profile phase1 up -d` (commands and output in infra-log).

### Phase 2 — Modeling (complete)
- Committed on branch `phase2-modeling` (commit `593637b`); follow-up fixes in
  `81749b7` (merge), `af8223d` (O(n^2) order lookup fix in fact build).
- DuckDB 1.0.0 star schema read from Postgres source:
  - `fact_order_items` — grain: one row per order line, surrogate key
    `fact_order_item_id`.
  - `dim_customer` — SCD Type 2 initial load (customer_sk, valid_from,
    valid_to, is_current).
  - `dim_product` — Type 1 (product_sk).
  - `dim_date` — pre-generated date dimension (date_sk).
- Analytical report re-run against the star schema (customer revenue ranking
  with RANK/PERCENT_RANK); results printed for comparison with Phase 1 OLTP
  report.
- Compose profiles: `phase2` starts postgres, duckdb (~2 GB RAM).
- Warehouse file at `WAREHOUSE_PATH=/warehouse/shopstream.duckdb` on shared
  volume. DuckDB is single-writer.

### Phase 3 — Orchestration (complete; verified end-to-end with real Airflow)
- Committed on branch `phase3-orchestration` (commit `e195f4b`).
- Airflow 2.7.3 (LocalExecutor) DAG `shopstream_orders_pipeline`:
  - `extract` — incremental Postgres `orders` extract by `updated_at` watermark
    (stored in `etl_watermark` in DuckDB warehouse), write Parquet to MinIO
    `raw/orders/dt=YYYYMMDD/orders_<run>.parquet` (run id in name; same-day
    re-runs never overwrite earlier files). Pushes the new watermark to XCom
    but does not write it yet.
  - `stage` — download Parquet from MinIO, **upsert** into DuckDB
    `staging_orders` by `order_id` (insert new, update existing; keeps every
    order ever extracted — nothing replaced). Advances the watermark to
    `max(updated_at)` **only after the upsert commits**.
  - `dbt run` — build `stg_orders` + `fct_order_revenue` (dbt-duckdb 1.6.0).
  - `dbt test` — 7 schema/data tests (unique/not_null/accepted_values), all pass.
- Tasks chained linearly to respect DuckDB single-writer.
- Airflow image built from `./airflow` with pinned deps (duckdb==1.0.0,
  dbt-core/dbt-duckdb==1.6.0, minio, pandas, pyarrow).
- MinIO image swapped to pullable
  `cgr.dev/chainguard/minio@sha256:a983f12acfd924339915814eac52147034055aaf58d3f1374f1f51dd4a1bc8e9`
  (healthcheck uses `mc admin info`; Chainguard ships `mc`, not `curl`).
- Phase 2 `run_star_schema.py` now copies Phase 3's tables
  (`etl_watermark`, `staging_orders`, `stg_orders`, `fct_order_revenue`) into
  the new build file before `os.replace`, so a Phase 2 rebuild never destroys
  Phase 3's watermark or staged data.
- Verified end-to-end 2026-12-28 with real Airflow: `docker compose --profile phase3 up -d` (postgres +
  minio + airflow), generator running, DAG triggered twice with
  `python -m airflow dags trigger`:
  run 1 `staging_orders`=572,345, watermark→`2026-12-28 20:08:37.048404+00`;
  run 2 `staging_orders`=**585,425 (increased, not duplicated)**, watermark→
  `2026-12-28 20:11:40.933028+00`; `dbt run` OK; `dbt test` PASS=7; MinIO
  gained a new Parquet object per run without overwriting earlier files.
- pgdata and warehouse volumes preserved (not removed).

### Remaining (not started)
- Phase 4 Spark — clickstream generator (5–20M events), PySpark clean/dedup/
  sessionize → Parquet partitioned by event_date.
- Phase 5 Streaming — Postgres logical replication, Debezium → Redpanda, Python
  consumer → MinIO raw/cdc/, offset resume.
- Phase 6 Lakehouse — Delta silver tables, MERGE of CDC events, time travel,
  OPTIMIZE/VACUUM; pin spark + delta-spark together.
- Phase 7 Quality — dbt tests + source freshness, Great Expectations checkpoint
  on raw data, bad-data generator flag, failing DAG gate before gold layer.
- Phase 8 Serving — Superset read-only to DuckDB dashboards (revenue trend,
  top products, order status mix, conversion funnel); note DuckDB single-writer.
