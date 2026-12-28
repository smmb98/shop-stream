# 03 — Orchestration (Phase 3)

## 1. The problem

Phase 2 built a DuckDB warehouse from Postgres, but each build is a manual,
one-shot Python script. If new orders arrive in Postgres, or an existing order
changes status, the warehouse does not pick them up until someone runs the
script again by hand.

We need an automated, repeatable pipeline that:

- Picks up only orders newer than the last run — not all 2.5M+ rows every time.
- Lands them in a file lake (MinIO) before transforming them.
- Transforms them with dbt (SQL) and runs tests to prove the result is sound.
- Never writes to the DuckDB warehouse file at the same time from two places,
  because DuckDB allows only one writer at a time.

Phase 3 is that pipeline, run on a schedule by Airflow.

## 2. Concepts

### Airflow (the orchestrator)

**What it is:** A free, open-source program that runs a sequence of jobs on a
schedule and remembers which job must finish before the next one starts.

**Everyday comparison:** A train timetable. The platform-cleaning job must
finish before the boarding job starts; Airflow is the signal box that holds each
train until the track ahead is clear.

**Real numbers from ShopStream:** Airflow 2.7.3 with LocalExecutor runs four
jobs one after another: extract → stage → dbt run → dbt test.

**Why it matters here:** Without Airflow, someone must remember to run the
pipeline and run the jobs in the right order by hand.

### DAG (Directed Acyclic Graph)

**What it is:** A flowchart of tasks with arrows showing the order, and no
loops — you can never return to a task you already finished.

**Everyday comparison:** A recipe. You chop vegetables, then heat the pan, then
cook. You never go back to "chop vegetables" after "cook" — that would be a
loop, which a recipe does not have.

**Real numbers from ShopStream:** The DAG `shopstream_orders_pipeline` has four
tasks chained linearly:

```
extract  -->  stage  -->  dbt run  -->  dbt test
```

- `extract` reads Postgres and writes Parquet. Nothing runs before it.
- `stage` waits for `extract` to finish, then loads Parquet into DuckDB.
- `dbt run` waits for `stage`, then builds the dbt tables.
- `dbt test` waits for `dbt run`, then proves the tables pass their tests.

**Why it matters here:** The arrows force DuckDB's single-writer rule to be
respected — only one task writes to the warehouse at a time.

### Task

**What it is:** One unit of work inside a DAG. Airflow runs each task, records
whether it succeeded or failed, and can retry it.

**Everyday comparison:** One step in the recipe — "chop onions" is one task.

**Real numbers from ShopStream:** Four tasks: `extract`, `stage`, `dbt_run`,
`dbt_test`.

**Why it matters here:** If `extract` fails, Airflow stops before `stage`, so
you never load incomplete data into DuckDB.

### Watermark

**What it is:** A saved timestamp. The pipeline remembers the last `updated_at`
it processed and, next run, only extracts rows newer than that.

**Everyday comparison:** A bookmark. You start reading this evening where the
bookmark is, not at page one.

**Real numbers from ShopStream:** The watermark lives in DuckDB table
`etl_watermark`. After the verified run it was
`2026-12-27 16:37:01.449352+00`. The next run extracts only
`updated_at > 2026-12-27 16:37:01.449352+00`.

**Why it matters here:** Re-scanning all 2.59M orders every run would waste
time; the watermark makes each run incremental.

### MinIO (the lake)

**What it is:** A free, open-source program that stores files like Amazon S3,
but runs on your own computer.

**Everyday comparison:** A filing cabinet in the basement. You drop a folder
(Parquet file) in; later another program fetches that same folder.

**Real numbers from ShopStream:** MinIO `RELEASE.2023-08-16T22-34-06Z` stores
the extracted orders as `raw/orders/dt=YYYYMMDD/orders.parquet`.

**Why it matters here:** Postgres → DuckDB directly would couple them tightly.
Writing to MinIO first decouples extract from transform: dbt reads the file,
not the live database.

### Parquet

**What it is:** A file format that stores data in columns, compact and fast for
analytics.

**Everyday comparison:** A spreadsheet where each column is stored on its own
page, so reading just the "revenue" column does not touch "customer" or "status".

**Real numbers from ShopStream:** 454,065 orders written to one Parquet file,
then read back into DuckDB.

**Why it matters here:** Parquet is the bridge between MinIO (file storage) and
DuckDB (analytics).

### DuckDB single-writer

**What it is:** DuckDB allows only one program to write to its warehouse file
at a time. Two writers at once corrupt or fail.

**Everyday comparison:** One notebook with one pen. Two people cannot write in
the same page at once without smudging.

**Real numbers from ShopStream:** `extract` writes the watermark to DuckDB, and
`stage` loads data into DuckDB. Airflow runs them one after another so they
never write at the same time.

**Why it matters here:** This is why the DAG tasks are chained linearly instead
of running in parallel.

### dbt (data build tool)

**What it is:** A free, open-source tool that transforms data using SQL
(select statements) and runs tests on the result.

**Everyday comparison:** A cookbook of recipes (SQL models) plus a food-safety
inspector (tests) that checks each dish before it leaves the kitchen.

**Real numbers from ShopStream:** dbt 1.6.0 with dbt-duckdb 1.6.0 builds two
tables — `stg_orders` (clean copy) and `fct_order_revenue` (order-level revenue
fact) — then runs 7 tests, all passing.

**Why it matters here:** The transformation logic lives in SQL files anyone can
read, not hidden inside Python.

## 3. What we built

- `airflow/Dockerfile` — `apache/airflow:2.7.3` plus pinned add-ons
  (`duckdb==1.0.0`, `psycopg2-binary==2.9.9`, `minio==7.1.12`, `pandas==2.0.3`,
  `pyarrow==13.0.0`, `dbt-core==1.6.0`, `dbt-duckdb==1.6.0`). Migrates the
  Airflow metadata database and starts the scheduler.
- `airflow/dags/shopstream_orders.py` — the DAG `shopstream_orders_pipeline`
  with tasks `extract`, `stage`, `dbt_run`, `dbt_test`. `extract` writes a
  uniquely-named Parquet object per run (run id in the name) and pushes the new
  watermark to XCom without writing it yet; `stage` upserts the Parquet into
  DuckDB `staging_orders` by `order_id` (insert new, update existing — every
  order ever extracted is kept, nothing is replaced) and only then advances the
  watermark.
- `dbt/dbt_project.yml`, `dbt/profiles.yml` — dbt project + DuckDB target at
  `WAREHOUSE_PATH=/warehouse/shopstream.duckdb`, one thread (single-writer).
- `dbt/models/staging/stg_orders.sql` + `sources.yml` + `schema.yml` — staging
  model, source, and 5 tests (unique/not_null/accepted_values).
- `dbt/models/marts/fct_order_revenue.sql` — order-level revenue fact, plus 2
  tests (unique/not_null on order_id).
- `docker-compose.yml` — `airflow` service builds from `./airflow`, profile
  `phase3`, mounts `./dbt` and `warehouse`, depends on `postgres` + `minio`
  healthy.
- `tools/verify_phase3.py` — assert-based check that runs extract + stage +
  dbt run + dbt test against real Postgres + the real DuckDB warehouse (MinIO
  stubbed in-memory where the image is unavailable).
- `docs/phase3.md` — phase reference: what, how to run, how to verify, five
  questions.

## 4. How data flows

```
Postgres orders (updated_at > watermark)
        |
        | extract reads new orders, writes a uniquely-named Parquet file
        v
MinIO raw/orders/dt=YYYYMMDD/orders_<run>.parquet   (lake; never overwrites same-day files)
        |
        | stage downloads Parquet, upserts into DuckDB staging_orders by order_id
        | (insert new, update existing; keeps all orders), THEN advances watermark
        v
DuckDB staging_orders   (one writer at a time)
        |
        | dbt run builds stg_orders + fct_order_revenue
        v
DuckDB marts (stg_orders, fct_order_revenue)
        |
        | dbt test runs 7 schema/data tests
        v
PASS = pipeline is sound
```

## 5. Commands to run it yourself

```bash
# 1. Copy the config template (never commit .env; it holds secrets)
cp .env.example .env

# 2. Start only Phase 3 services (postgres, minio, airflow)
docker compose --profile phase3 up -d

# 3. Watch Airflow migrate its metadata DB and start the scheduler
docker compose --profile phase3 logs -f airflow

# 4. Trigger the DAG (from another shell)
docker compose --profile phase3 exec airflow \
  python -m airflow dags trigger shopstream_orders_pipeline

# 5. Watch the DAG run (extract -> stage -> dbt run -> dbt test)
docker compose --profile phase3 logs -f airflow

# 6. Teardown (keeps pgdata and warehouse volumes; use docker compose down -v to wipe all)
docker compose --profile phase3 down
```

## 6. Results

`docker compose --profile phase3 up -d` was run end-to-end with real Airflow (postgres + minio +
airflow) and the DAG triggered twice with `python -m airflow dags trigger`.
MinIO uses the pullable Chainguard image. The generator (phase1) was left
running so new orders arrive between runs. Against real Postgres and the real
shared DuckDB warehouse:

- Run 1 (manual trigger): extract wrote Parquet object
  `orders/dt=20261228/orders_manual__2026-12-28T20:08:37+00:00.parquet`,
  staged → `staging_orders` = 572,345 rows, watermark →
  `2026-12-28 20:08:37.048404+00`. `dbt run` + `dbt test` PASS=7.
- Run 2 (manual trigger, generator adding orders meanwhile): wrote
  `orders/dt=20261228/orders_manual__2026-12-28T20:11:36+00:00.parquet`,
  staged → `staging_orders` = **585,425 rows (not replaced, not duplicated)**,
  watermark → `2026-12-28 20:11:40.933028+00`. Earlier Parquet object from run
  1 preserved (run id in object name). `dbt run` + `dbt test` PASS=7.

pgdata and warehouse volumes were NOT removed.

## 7. What we learned

An orchestrator (Airflow) turns a manual script into a scheduled, ordered
pipeline. The DAG's linear chain respects DuckDB's single-writer rule, the
watermark makes each run incremental, and writing to MinIO first decouples
extract from transform. dbt keeps the transformation in readable SQL with tests
that prove the result.

## 8. Five check questions

1. What is a DAG, in plain words?
2. Why are the four DAG tasks chained one after another instead of in parallel?
3. What does the watermark store, and why does it matter?
4. Why does the pipeline write to MinIO (Parquet) before dbt transforms it?
5. How many dbt tests pass, and what keeps a re-run from duplicating rows?

Answers:

1. A DAG is a flowchart of tasks with arrows showing order and no loops — you
   never return to a task already finished.
2. DuckDB allows only one writer at a time to its warehouse file; serializing
   the tasks prevents two tasks from writing to DuckDB at once.
3. The last `updated_at` processed, saved in DuckDB table `etl_watermark`; the
   next run extracts only `updated_at > watermark`, so it is incremental and
   does not re-scan all 2.5M+ rows.
4. Writing Parquet to MinIO first decouples extract from transform: dbt reads
   the file, not the live Postgres database.
5. PASS=7; they cover `stg_orders` (5 tests) and `fct_order_revenue` (2
   tests). A re-run is safe because the watermark only moves forward after
   `stage` commits, staging upserts by `order_id` (insert new, update existing,
   so re-extracting the same batch adds zero duplicate rows), and each Parquet
   object name includes the run id so same-day re-runs never overwrite earlier
   files.
