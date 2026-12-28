# Project — context

## Project
ShopStream — end-to-end e-commerce analytics platform running entirely locally
with Docker Compose and free, open-source tools. Built as a data-engineering
portfolio project across 8 phases.

## Status
- Phase 1 (Foundations): complete — Postgres OLTP (customers, products, orders,
  order_items, payments), Python + Faker generator (continuous inserts + status
  updates), load test (app queries + heavy report, before/during latency).
- Phase 2 (Modeling): complete — DuckDB star schema (fact_order_items,
  dim_customer SCD Type 2, dim_product, dim_date with surrogate keys) built from
  Postgres source, report re-run against the star schema.
- Phase 3 (Orchestration): complete — Airflow DAG: incremental extract by
  updated_at watermark → Parquet in MinIO raw/ → DuckDB staging → dbt run → dbt test.
- Phases 4–8: not started.

## Branch
Working on `phase3-orchestration`. Phases 1–2 are committed on `phase1-foundations` / `phase2-modeling`. Phase 3 committed on `phase3-orchestration`. Never commit to `main`; use feature/dev branches, one commit per phase.

## Stack (pinned, no :latest, free & open-source only)
- Postgres 15.4 (OLTP source)
- Python 3.11-slim + psycopg2-binary==2.9.9 + faker==21.0.0 (generators)
- MinIO cgr.dev/chainguard/minio@sha256:a983f12acfd924339915814eac52147034055aaf58d3f1374f1f51dd4a1bc8e9 (S3-compatible lake)
- DuckDB 1.0.0 (warehouse)
- Airflow 2.7.3 (LocalExecutor)
- bitnami/spark 3.5.1 (PySpark)
- Redpanda v23.1.7 + Debezium connect 2.4.2.Final (CDC streaming)
- Apache Superset (custom image with duckdb-engine)
- dbt with dbt-duckdb; Great Expectations

## Working rules
1. One phase at a time; build only the phase named.
2. Everything via docker compose with profiles phase1..phase8; under 12 GB RAM.
3. Pin every image tag and package version.
4. Config via .env with committed .env.example; no secrets in git.
5. Healthchecks + depends_on condition: service_healthy.
6. No Makefile required: `docker compose --profile phaseN up -d` / `docker compose down -v` / `docker compose logs -f <svc>`.
7. docs/phaseN.md per phase: what, how to run, how to verify, 5 questions.
8. Root README kept updated with architecture diagram.
9. After building, run it and verify; report commands and output.
10. No tools outside the stack without asking first.

## Files maintained by this context
- docs/history.md — phase log (completed / remaining)
- docs/infra-log.md — infrastructure and compose structure
- docs/map.md — task → files index
