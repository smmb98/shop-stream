FROM apache/airflow:2.7.3

USER root

# Phase 3/7 orchestration dependencies (all pinned, free & open-source).
# duckdb + psycopg2-binary: incremental extract from Postgres + DuckDB staging.
# minio + pandas + pyarrow: write/read Parquet to/from the MinIO lake.
# dbt-core + dbt-duckdb: dbt run + dbt test against the DuckDB warehouse.
RUN python -m pip install --no-cache-dir \
    duckdb==1.0.0 \
    psycopg2-binary==2.9.9 \
    minio==7.1.12 \
    pandas==2.0.3 \
    pyarrow==13.0.0 \
    dbt-core==1.6.0 \
    dbt-duckdb==1.6.0

# dbt writes target/ into the project dir; keep it on the mounted /dbt volume.
ENV DBT_PROJECT_DIR=/dbt \
    DBT_PROFILES_DIR=/dbt \
    PATH="/root/.local/bin:$PATH"

USER root

WORKDIR /opt/airflow
