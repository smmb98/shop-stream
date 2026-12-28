# Infrastructure log

## Compose profiles (all phases)
Every service carries a Compose profile (`phase1` ... `phase8`). Only containers
needed for a phase start. Single-phase usage stays well under 12 GB RAM.

| Phase | Services | Approx memory |
|---|---|---|
| 1 Foundations | postgres, generator, loadtest | ~2 GB |
| 2 Modeling | postgres, duckdb | ~2 GB |
| 3 Orchestration | postgres, minio, airflow | ~4 GB |
| 4 Spark | minio, spark-master, spark-worker | ~4 GB |
| 5 Streaming | postgres, redpanda, debezium, minio, cdc-consumer | ~5 GB |
| 6 Lakehouse | minio, spark-master, spark-worker | ~4 GB |
| 7 Quality | postgres, minio, airflow, great-expectations | ~4 GB |
| 8 Serving | duckdb, superset | ~2 GB |

## Pinned images & versions
- postgres:15.4
- python:3.11-slim (generator, loadtest, duckdb tool)
- psycopg2-binary==2.9.9, faker==21.0.0, duckdb==1.0.0
- minio/minio:RELEASE.2023-08-16T22-34-06Z
- apache/airflow:2.7.3 (LocalExecutor, sqlite metadata db) — phase 3/7 worker
  image built from `./airflow/Dockerfile` with pinned add-ons:
  duckdb==1.0.0, psycopg2-binary==2.9.9, minio==7.1.12, pandas==2.0.3,
  pyarrow==13.0.0, dbt-core==1.6.0, dbt-duckdb==1.6.0
- bitnami/spark:3.5.1 (master + worker)
- docker.redpanda.com/vectorized/redpanda:v23.1.7
- debezium/connect:2.4.2.Final

## Volumes
- pgdata — Postgres data (phase 1, 2, 3, 5)
- miniodata — MinIO data (phase 3–7)
- warehouse — shared DuckDB warehouse file + parquet (phase 2, 3, 6, 8)
- airflow-logs — Airflow logs (phase 3, 7)

## Healthchecks & startup order
- postgres: `pg_isready -U $POSTGRES_USER -d $POSTGRES_DB`
- minio: `curl -f http://localhost:9000/minio/health/live`
- spark-master: `curl -f http://localhost:8080/`
- redpanda: `rpk cluster health`
- Dependent services use `depends_on: condition: service_healthy`.

## No Makefile required (all via docker compose)
- `docker compose --profile phaseN up -d` — start services for phase N (detached)
- `docker compose down -v --remove-orphans` — stop and remove all containers + volumes
- `docker compose logs -f <svc>` — stream logs for a service
- `docker compose down -v` — alias-style clean slate (wipes volumes)

## Config
- .env.example committed (template, no secrets); .env gitignored.
- Variables: POSTGRES_USER/PASSWORD/DB, MINIO_ROOT_USER/PASSWORD,
  GEN_INTERVAL_SECONDS, GEN_ORDERS_PER_CYCLE, GEN_STATUS_UPDATE_CYCLES,
  AIRFLOW_UID, WAREHOUSE_PATH.

## Phase 1 verification (run 2026-12-27)
Commands run:
```
cp .env.example .env
docker compose --profile phase1 up -d
docker compose --profile phase1 logs -f generator
docker compose --profile phase1 run --rm loadtest
docker compose --profile phase1 down -v
```
- `postgres` reached healthy (pg_isready); generator connected and inserted
  orders each cycle; status sweeps bumped `updated_at` on non-terminal orders.
- Load test printed EXPLAIN ANALYZE for app queries, then a BEFORE window
  (60s) and DURING window (60s with heavy report on a second connection),
  followed by per-query-type p50/p95/mean/RPS and the report run count/mean
  latency. Throughput fell during the report (HTAP contention), confirming
  phase-1 acceptance criteria.
- `docker compose --profile phase1 down -v` removed containers and the pgdata volume (clean slate).

## Phase 3 verification (run 2026-12-28)

`docker compose --profile phase3 up -d` was run end-to-end with real Airflow (postgres + minio +
airflow) and the DAG triggered twice with `python -m airflow dags trigger`.
MinIO uses the pullable Chainguard image
`cgr.dev/chainguard/minio@sha256:a983f12acfd924339915814eac52147034055aaf58d3f1374f1f51dd4a1bc8e9`
(its healthcheck uses `mc admin info` since Chainguard ships `mc`, not
`curl`). The generator (phase1) was left running so new orders arrive between
runs. Against real Postgres (`shop-stream_pgdata` volume) and the real shared
DuckDB warehouse (`shop-stream_warehouse` volume):

```
# start phase 1+3 (postgres, generator, minio, airflow)
docker compose --profile phase1 --profile phase3 up -d

# wait for airflow scheduler healthy, then trigger run 1
docker compose --profile phase3 exec -T airflow \
  python -m airflow dags trigger shopstream_orders_pipeline

# trigger run 2 after the generator adds new orders
docker compose --profile phase3 exec -T airflow \
  python -m airflow dags trigger shopstream_orders_pipeline
```

Result:

- Run 1: extract wrote Parquet object
  `orders/dt=20261228/orders_manual__2026-12-28T20:08:37+00:00.parquet`,
  staged → `staging_orders` = 572,345 rows, watermark →
  `2026-12-28 20:08:37.048404+00`. `dbt run` + `dbt test` PASS=7.
- Run 2: wrote Parquet object
  `orders/dt=20261228/orders_manual__2026-12-28T20:11:36+00:00.parquet`,
  staged → `staging_orders` = **585,425 rows (increased, not duplicated)**,
  watermark → `2026-12-28 20:11:40.933028+00`. Earlier Parquet object from run
  1 preserved (run id in object name). `dbt run` + `dbt test` PASS=7.

The pgdata and warehouse volumes were NOT removed (they persist across
phases). Phase 2's rebuild (`tools/duckdb/run_star_schema.py`) was also
re-run and confirmed to preserve Phase 3's tables
(`etl_watermark`, `staging_orders`, `stg_orders`, `fct_order_revenue`) and the
watermark before replacing the warehouse file.
