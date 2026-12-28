"""Phase 3 Orchestration: incremental orders extract -> MinIO Parquet ->
DuckDB staging -> dbt run -> dbt test.

Data flow (one Airflow DAG run):
  1. extract_orders  -- read Postgres orders updated since the last watermark
                         (stored in DuckDB table `etl_watermark`), write them
                         as a Parquet file to MinIO bucket `raw/`. The object
                         name includes the Airflow run id so re-runs the same
                         day never overwrite an earlier Parquet file. The new
                         watermark (max(updated_at)) is pushed to XCom but NOT
                         written to DuckDB yet.
  2. load_staging    -- download the Parquet from MinIO and upsert it into
                         DuckDB table `staging_orders` by `order_id` (INSERT
                         ... ON CONFLICT), keeping every order ever seen.
                         Only after the upsert commits is the watermark
                         advanced to max(updated_at).
  3. dbt_run         -- dbt run: build stg_orders + fct_order_revenue.
  4. dbt_test        -- dbt test: schema/data tests on the models above.

Tasks are chained linearly so DuckDB's single-writer limit is never violated
(one task writes the warehouse file at a time), and the watermark only moves
forward after staging has durably loaded the batch.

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
    # ponytail: DELETE + INSERT works whether or not etl_watermark carries a
    # PRIMARY KEY constraint (the table is created IF NOT EXISTS, so an older
    # warehouse file may lack one). Ceiling: not concurrent-safe, but the DAG
    # serializes all warehouse writes anyway.
    con.execute("DELETE FROM etl_watermark WHERE table_name = 'orders'")
    con.execute(
        "INSERT INTO etl_watermark (table_name, updated_at) VALUES ('orders', ?)",
        [value],
    )


def extract_orders(**context):
    import pandas as pd

    ti = context["ti"]
    run_id = context["run_id"]

    warehouse = duckdb.connect(database=WAREHOUSE_PATH)
    try:
        watermark = read_watermark(warehouse)
    finally:
        warehouse.close()

    con = pg_conn()
    try:
        if watermark is None:
            df = pd.read_sql_query(
                "SELECT order_id, customer_id, status, total_cents, "
                "created_at, updated_at FROM orders ORDER BY updated_at",
                con,
            )
        else:
            df = pd.read_sql_query(
                "SELECT order_id, customer_id, status, total_cents, "
                "created_at, updated_at FROM orders WHERE updated_at > %s "
                "ORDER BY updated_at",
                con,
                params=[watermark],
            )
    finally:
        con.close()

    if df.empty:
        print(
            f"[phase3] extract: no new orders since watermark={watermark}",
            flush=True,
        )
        ti.xcom_push(key="object_name", value=None)
        ti.xcom_push(key="watermark", value=watermark)
        return

    import io
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)

    execution_date = context["logical_date"].strftime("%Y%m%d")
    # ponytail: unique object name per run; same-day re-runs never clobber an
    # earlier Parquet file. Ceiling: object name grows unboundedly; add a
    # lifecycle rule / prefix cleanup if bucket churn matters.
    object_name = f"{MINIO_PREFIX}/dt={execution_date}/orders_{run_id}.parquet"

    client = minio_client()
    ensure_bucket(client)
    client.put_object(
        MINIO_BUCKET, object_name, buffer,
        length=buffer.getbuffer().nbytes,
        content_type="application/octet-stream",
    )

    new_watermark = df["updated_at"].max()
    # ponytail: XCom values must be JSON-serializable, so store the watermark
    # as an ISO string; load_staging parses it back into DuckDB (which casts
    # the string to TIMESTAMPTZ).
    new_watermark_str = new_watermark.isoformat()
    print(
        f"[phase3] extract: wrote {len(df)} orders to "
        f"s3://{MINIO_BUCKET}/{object_name}; new watermark -> {new_watermark_str}",
        flush=True,
    )
    ti.xcom_push(key="object_name", value=object_name)
    ti.xcom_push(key="watermark", value=new_watermark_str)


def load_staging(**context):
    ti = context["ti"]
    object_name = ti.xcom_pull(task_ids="extract", key="object_name")
    new_watermark = ti.xcom_pull(task_ids="extract", key="watermark")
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
            "CREATE TABLE IF NOT EXISTS etl_watermark "
            "(table_name VARCHAR PRIMARY KEY, updated_at TIMESTAMPTZ)"
        )
        con.execute(
            "CREATE TABLE IF NOT EXISTS staging_orders ("
            "order_id BIGINT PRIMARY KEY,"
            "customer_id BIGINT,"
            "status VARCHAR,"
            "total_cents BIGINT,"
            "created_at TIMESTAMPTZ,"
            "updated_at TIMESTAMPTZ)"
        )
        con.execute(
            "CREATE OR REPLACE TABLE _stg_batch AS "
            f"SELECT * FROM read_parquet('{local_path}')"
        )
        # ponytail: upsert by order_id keeps all orders ever extracted instead
        # of replacing the table each batch. Uses INSERT (new) + UPDATE
        # (existing) matched on order_id so it works whether or not
        # staging_orders already carries a PRIMARY KEY. Ceiling: two passes
        # over _stg_batch; fine at current scale.
        con.execute(
            "INSERT INTO staging_orders "
            "SELECT * FROM _stg_batch "
            "WHERE order_id NOT IN (SELECT order_id FROM staging_orders)"
        )
        con.execute(
            "UPDATE staging_orders s SET "
            "customer_id = b.customer_id,"
            "status = b.status,"
            "total_cents = b.total_cents,"
            "created_at = b.created_at,"
            "updated_at = b.updated_at "
            "FROM _stg_batch b WHERE s.order_id = b.order_id"
        )
        count = con.execute("SELECT count(*) FROM staging_orders").fetchone()[0]
        # Advance the watermark ONLY after the load committed, so a failed
        # load never skips orders on the next run.
        if new_watermark is not None:
            write_watermark(con, new_watermark)
        con.commit()
        con.execute("DROP TABLE IF EXISTS _stg_batch")
        con.commit()
    finally:
        con.close()

    print(
        f"[phase3] stage: staging_orders = {count} rows (upsert by order_id)",
        flush=True,
    )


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
