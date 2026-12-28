# Phase 3 — Orchestration (Airflow)

## What was built

An Airflow 2.7.3 (LocalExecutor) DAG that orchestrates the incremental
orders pipeline:

1. **extract** — read Postgres `orders` updated since the last watermark
   (`etl_watermark` table in the DuckDB warehouse), write them as Parquet to
   MinIO bucket `raw/`. The object name includes the Airflow run id so
   re-runs the same day never overwrite an earlier Parquet file. The new
   watermark (`max(updated_at)`) is pushed to XCom but is **not** written to
   DuckDB yet.
2. **stage** — download the Parquet from MinIO and **upsert** it into DuckDB
   table `staging_orders` by `order_id` (insert new, update existing), keeping
   every order ever extracted instead of replacing the table each batch. The
   watermark is advanced to `max(updated_at)` **only after the upsert commits**,
   so a failed load never skips orders on the next run.
3. **dbt run** — build `stg_orders` (cleansed copy of `staging_orders`) and
   `fct_order_revenue` (order-level revenue fact).
4. **dbt test** — schema/data tests (unique/not_null/accepted_values).

Tasks are chained linearly so DuckDB's single-writer limit is never violated.

Data flow:
```
Postgres orders --(updated_at watermark)--> Parquet (MinIO raw/) -->
DuckDB staging_orders (upsert by order_id) --> dbt (stg_orders + fct_order_revenue) --> dbt test
```

The warehouse lives at `WAREHOUSE_PATH=/warehouse/shopstream.duckdb` on the
shared Docker volume, so Phase 3 reuses the Phase 2 DuckDB file. Phase 2's
full warehouse rebuild copies Phase 3's tables (`etl_watermark`,
`staging_orders`, `stg_orders`, `fct_order_revenue`) into the new build file
before replacing the old one, so a Phase 2 re-run never destroys Phase 3's
watermark or staged data.

## Files

- `airflow/Dockerfile` — `apache/airflow:2.7.3` + pinned `duckdb==1.0.0`,
  `psycopg2-binary==2.9.9`, `minio==7.1.12`, `pandas==2.0.3`, `pyarrow==13.0.0`,
  `dbt-core==1.6.0`, `dbt-duckdb==1.6.0` (pin list lives in the Dockerfile;
  there is no separate `requirements.txt`). Migrates the Airflow metadata DB
  and runs the scheduler.
- `airflow/dags/shopstream_orders.py` — the `shopstream_orders_pipeline` DAG
  (schedule `@once`, manual trigger supported).
- `dbt/dbt_project.yml`, `dbt/profiles.yml` — dbt project + DuckDB target
  (`/warehouse/shopstream.duckdb`, 1 thread).
- `dbt/models/staging/stg_orders.sql` + `sources.yml` + `schema.yml` — staging
  model + source + tests.
- `dbt/models/marts/fct_order_revenue.sql` — order-level revenue fact.
- `docker-compose.yml` — `airflow` service now builds from `./airflow` with
  profile `phase3`, mounts `./dbt:/dbt` and `warehouse:/warehouse:rw`, depends
  on `postgres` + `minio` healthy.
- `.env.example` — added `MINIO_ENDPOINT=minio:9000`.

## How to run it

```bash
# 1. Create .env from the committed template
cp .env.example .env

# 2. Start Phase 3 only (postgres + minio + airflow), detached
docker compose --profile phase3 up -d

# 3. Watch Airflow migrate the metadata DB and start the scheduler
docker compose --profile phase3 logs -f airflow

# 4. Trigger the DAG (from another shell, inside the airflow container)
docker compose --profile phase3 exec airflow \
  airflow dags trigger --dag-id shopstream_orders_pipeline

# 5. Watch the DAG run (extract -> stage -> dbt run -> dbt test)
docker compose --profile phase3 logs -f airflow

# 6. Teardown (keeps the pgdata and warehouse volumes — Postgres data and
# the DuckDB warehouse persist across runs; that's by design, they're shared
# across phases)
docker compose --profile phase3 down
# Clean slate (wipes pgdata AND warehouse too): docker compose --profile phase1 --profile phase3 down -v   # <- do not use unless you want to lose phase 1-3 data
```

Startup order: `airflow` waits on `postgres` and `minio` healthy
(`depends_on: condition: service_healthy`). The entrypoint runs
`airflow db migrate` then `airflow scheduler`.

## How to verify it

```bash
# A. DAG appears and runs end-to-end
docker compose --profile phase3 exec airflow \
  airflow dags list | grep shopstream_orders_pipeline
docker compose --profile phase3 exec airflow \
  airflow dags trigger --dag-id shopstream_orders_pipeline

# B. MinIO raw/orders parquet object exists
docker compose --profile phase3 exec minio \
  mc ls minio/raw/orders/   # requires mc; or use the MinIO console :9001

# C. DuckDB staging_orders loaded with rows
docker compose exec duckdb python -c "
import duckdb
con = duckdb.connect('/warehouse/shopstream.duckdb')
print(con.execute(\"SELECT count(*) FROM staging_orders\").fetchone()[0])
con.close()
"

# D. dbt models built and tests pass
docker compose --profile phase3 exec airflow \
  dbt run --project-dir /dbt --profiles-dir /dbt
docker compose --profile phase3 exec airflow \
  dbt test --project-dir /dbt --profiles-dir /dbt
```

Expected: `staging_orders` row count equals the number of new orders since the
watermark; `dbt run` builds `stg_orders` + `fct_order_revenue`; `dbt test`
passes all 7 tests.

## Verification (this environment)

`docker compose --profile phase3 up -d` was run end-to-end with real Airflow (postgres + minio +
airflow) and the DAG triggered twice with `airflow dags trigger`. MinIO uses
the pullable Chainguard image
`cgr.dev/chainguard/minio@sha256:a983f12acfd924339915814eac52147034055aaf58d3f1374f1f51dd4a1bc8e9`
(its healthcheck uses `mc admin info` since Chainguard ships `mc`, not
`curl`). The generator (phase1) was left running so new orders arrive between
runs. Against real Postgres (`shop-stream_pgdata` volume) and the real shared
DuckDB warehouse (`shop-stream_warehouse` volume):

- Run 1 (manual trigger): extract wrote Parquet object
  `orders/dt=20261228/orders_manual__2026-12-28T20:08:37+00:00.parquet`,
  staged → `staging_orders` = 572,345 rows, watermark →
  `2026-12-28 20:08:37.048404+00`. `dbt run` + `dbt test` PASS=7.
- Run 2 (manual trigger, generator adding orders meanwhile): wrote
  `orders/dt=20261228/orders_manual__2026-12-28T20:11:36+00:00.parquet`,
  staged → `staging_orders` = **585,425 rows (not replaced, not duplicated)**,
  watermark → `2026-12-28 20:11:40.933028+00`. Earlier Parquet object from run
  1 preserved (run id in object name). `dbt run` + `dbt test` PASS=7.

pgdata and warehouse volumes were NOT removed (they persist across phases).
Phase 2's rebuild (`tools/duckdb/run_star_schema.py`) was also re-run and
confirmed to preserve Phase 3's tables
(`etl_watermark`, `staging_orders`, `stg_orders`, `fct_order_revenue`) and the
watermark before replacing the warehouse file.

## Backfill incident (2026-12-28)

After the two verified DAG runs, a comparison found `staging_orders` (585,425
rows) far behind Postgres `orders` (3,145,050 rows). The missing ~2.5M orders
were **not** created after Run 2 — they already existed in Postgres before
Run 1, but were never extracted.

**Root cause:** `verify_phase3.py` (line 43) hard-codes
`WATERMARK_RESET = "2026-12-27 16:00:00+00"` and calls `reset_watermark()` which
writes that value directly into the **real** DuckDB warehouse's `etl_watermark`
table. If `verify_phase3.py` ran before the real Airflow DAG, it left the
watermark at `2026-12-27 16:00:00+00`. The DAG's `extract` task queries
`SELECT ... FROM orders WHERE updated_at > watermark`, so every order with
`updated_at <= 2026-12-27 16:00:00+00` was silently skipped on Run 1 and Run 2.
Only orders created after that cutoff were ever extracted (572,345 + 13,080 =
585,425). The ~2.5M older orders sat in Postgres untouched.

**Fix applied:** deleted the watermark row (set it to `NULL`), which makes
`extract_orders` use its `watermark is None` branch and do a full-table scan
of all 3,145,050 orders. The DAG ran extract → stage → dbt run → dbt test
successfully; `staging_orders` now = 3,145,050 (matches Postgres exactly).

**Key lesson:** the first run of an incremental pipeline must load *all*
history (watermark = `NULL` / no watermark row). Later runs load only changes
(`updated_at > watermark`). A pre-set watermark from a test or prior run
silently drops historical data.

**Prevention:** `verify_phase3.py` now copies the warehouse to a temp file and
runs all extract/stage/dbt work against the copy. The real warehouse's
watermark is never modified by the verification script.

1. **Why does the DAG store a watermark in DuckDB?**
   So each run extracts only orders newer than `max(updated_at)` from the
   previous run — incremental, idempotent extraction without re-scanning all
   2.5M+ rows.
2. **Why are DAG tasks chained linearly (extract → stage → dbt run → dbt test)?**
   DuckDB allows only one writer at a time to the warehouse file. Serializing
   tasks prevents concurrent-write conflicts between the staging load and dbt.
3. **Why does Airflow build from `./airflow` instead of `apache/airflow:2.7.3`?**
   Phase 3 needs `dbt-core`, `dbt-duckdb`, `duckdb`, `psycopg2-binary`,
   `minio`, `pandas`, `pyarrow` installed in the worker image; the base image
   lacks them. Versions are pinned for reproducibility.
4. **How does dbt connect to DuckDB?**
   Via `dbt-duckdb==1.6.0` with `profiles.yml` pointing at
   `/warehouse/shopstream.duckdb`, 1 thread — the same shared warehouse file
   Phase 2 wrote and Phase 8 reads read-only.
5. **What happens on a re-run/backfill?**
   The watermark is `ON CONFLICT ... DO UPDATE` and only moves forward after
   `stage` commits; staging upserts by `order_id` (insert new, update existing)
   so re-extracting the same batch doesn't duplicate rows; Parquet object names
   include the run id so same-day re-runs don't overwrite earlier files. The
   DAG can be re-run safely without duplicating rows or failing on repeat.
