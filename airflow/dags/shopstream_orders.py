"""Phase 3 Orchestration: incremental orders extract -> MinIO Parquet ->
DuckDB staging -> dbt run -> dbt test.

Data flow (one Airflow DAG run):
  1. extract_orders   -- read Postgres orders updated since the last watermark
                         (stored in the DuckDB warehouse), write them as a
                         Parquet file to MinIO bucket `raw/`, advance the
                         watermark to max(updated_at).
  2. load_staging     -- download the Parquet from MinIO and load it into
                         DuckDB table `staging_orders` (CREATE OR REPLACE).
  3. dbt_run          -- dbt run: build stg_orders + fct_order_revenue tables.
  4. dbt_test         -- dbt test: schema/data tests on the models above.

The DAG is triggered manually or on a schedule; tasks are chained linearly so
DuckDB's single-writer limit is never violated (one task writes at a time).

Environment variables (see .env.example):
  PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE   Postgres OLTP source
  MINIO_ENDPOINT, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD   MinIO lake
  WAREHOUSE_PATH                                   DuckDB warehouse file
"""

from __future__ import annotations

from datetime import datetime

import duckdb
import psycopg2
from minio import Minio

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PGHOST = "postgres"
PGPORT = 5432
PGUSER = "shopstream"
PGPASSWORD = "shopstream"
PGDATABASE = "oltp"

MINIO_ENDPOINT = "minio:9000"
MINIO_USER = "minioadmin"
MINIO_PASSWORD = "minioadmin"
MINIO_BUCKET = "raw"
MINIO_PREFIX = "orders"

WAREHOUSE_PATH = "/warehouse/shopstream.duckdb"

DEFAULT_ARGS = {
    "owner": "shopstream",
    "depends_on_past": False,
    "retries": 1,
}


def pg_conn():
    return psycopg2.connect(
        host=PGHOST, port=PGPORT, user=PGUSER,
        password=PGPASSWORD, dbname=PGDATABASE,
    )


def minio_client():
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_USER,
        secret_key=MINIO_PASSWORD,
        secure=False,
    )


def ensure_bucket(client):
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)


def read_watermark(con):
    con.execute(
        "CREATE TABLE IF NOT EXISTS etl_watermark "
        "(table_name VARCHAR PRIMARY KEY, updated_at TIMESTAMPTZ)"
    )
    row = con.execute(
        "SELECT updated_at FROM etl_watermark WHERE table_name = 'orders'"
    ).fetchone()
    return row[0] if row and row[0] is not None else None


def write_watermark(con, value):
    con.execute(
        "INSERT INTO etl_watermark (table_name, updated_at) VALUES ('orders', ?) "
        "ON CONFLICT (table_name) DO UPDATE SET updated_at = EXCLUDED.updated_at",
        [value],
    )


def extract_orders(**context):
    import pandas as pd

    ti = context["ti"]

    warehouse = duckdb.connect(database=WAREHOUSE_PATH)
    try:
        watermark = read_watermark(warehouse)
    finally:
        warehouse.close()

    con = pg_conn()
    try:
        if watermark is None:
            df = pd.read_sql_query("SELECT * FROM orders ORDER BY updated_at", con)
        else:
            df = pd.read_sql_query(
                "SELECT * FROM orders WHERE updated_at > %s ORDER BY updated_at",
                con, params=[watermark],
            )
    finally:
        con.close()

    if df.empty:
        print(f"[phase3] extract: no new orders since watermark={watermark}", flush=True)
        ti.xcom_push(key="row_count", value=0)
        ti.xcom_push(key="object_name", value=None)
        return

    import io
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)

    execution_date = context["logical_date"].strftime("%Y%m%d")
    object_name = f"{MINIO_PREFIX}/dt={execution_date}/orders.parquet"

    client = minio_client()
    ensure_bucket(client)
    client.put_object(
        MINIO_BUCKET, object_name, buffer,
        length=buffer.getbuffer().nbytes,
        content_type="application/octet-stream",
    )

    warehouse = duckdb.connect(database=WAREHOUSE_PATH)
    try:
        write_watermark(warehouse, df["updated_at"].max())
        warehouse.commit()
    finally:
        warehouse.close()

    print(
        f"[phase3] extract: wrote {len(df)} orders to "
        f"s3://{MINIO_BUCKET}/{object_name}; watermark -> {df['updated_at'].max()}",
        flush=True,
    )
    ti.xcom_push(key="row_count", value=len(df))
    ti.xcom_push(key="object_name", value=object_name)


def load_staging(**context):
    ti = context["ti"]
    object_name = ti.xcom_pull(task_ids="extract", key="object_name")
    if not object_name:
        print("[phase3] stage: no parquet object to load", flush=True)
        return

    client = minio_client()
    ensure_bucket(client)
    response = client.get_object(MINIO_BUCKET, object_name)
    try:
        data = response.read()
    finally:
        response.close()
        response.release_conn()

    local_path = "/tmp/staging_orders.parquet"
    with open(local_path, "wb") as f:
        f.write(data)

    con = duckdb.connect(database=WAREHOUSE_PATH)
    try:
        con.execute(
            f"CREATE OR REPLACE TABLE staging_orders AS "
            f"SELECT * FROM read_parquet('{local_path}')"
        )
        count = con.execute("SELECT count(*) FROM staging_orders").fetchone()[0]
        con.commit()
    finally:
        con.close()

    print(f"[phase3] stage: staging_orders = {count} rows", flush=True)


with DAG(
    dag_id="shopstream_orders_pipeline",
    description="Incremental orders extract -> MinIO Parquet -> DuckDB staging -> dbt",
    start_date=datetime(2026, 1, 1),
    schedule="@once",
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["phase3", "shopstream"],
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_orders,
    )

    stage = PythonOperator(
        task_id="stage",
        python_callable=load_staging,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="dbt run --project-dir /dbt --profiles-dir /dbt",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="dbt test --project-dir /dbt --profiles-dir /dbt",
    )

    extract >> stage >> dbt_run >> dbt_test
