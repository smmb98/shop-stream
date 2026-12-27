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
- apache/airflow:2.7.3 (LocalExecutor, sqlite metadata db)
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

## Makefile targets
- make up-phaseN — `docker compose --profile phaseN up -d`
- make down — `docker compose down -v --remove-orphans`
- make logs <svc> — `docker compose logs -f <svc>`
- make reset — alias for down

## Config
- .env.example committed (template, no secrets); .env gitignored.
- Variables: POSTGRES_USER/PASSWORD/DB, MINIO_ROOT_USER/PASSWORD,
  GEN_INTERVAL_SECONDS, GEN_ORDERS_PER_CYCLE, GEN_STATUS_UPDATE_CYCLES,
  AIRFLOW_UID, WAREHOUSE_PATH.

## Phase 1 verification (run 2026-12-27)
Commands run:
```
cp .env.example .env
make up-phase1
make logs generator
docker compose --profile phase1 run --rm loadtest
make down -v
```
- `postgres` reached healthy (pg_isready); generator connected and inserted
  orders each cycle; status sweeps bumped `updated_at` on non-terminal orders.
- Load test printed EXPLAIN ANALYZE for app queries, then a BEFORE window
  (60s) and DURING window (60s with heavy report on a second connection),
  followed by per-query-type p50/p95/mean/RPS and the report run count/mean
  latency. Throughput fell during the report (HTAP contention), confirming
  phase-1 acceptance criteria.
- `make down -v` removed containers and the pgdata volume (clean slate).
