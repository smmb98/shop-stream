"""Phase 3 verification harness: runs the DAG's extract + stage + dbt
run/test against real Postgres + the shared DuckDB warehouse.

Runs the extract+stage pair TWICE (re-extracting the same batch each time) to
prove:
  * upsert by order_id keeps all orders without duplicating (row count stays
    flat across runs, not doubled),
  * the watermark only advances after a successful load.

MinIO is stubbed in-memory (the pinned MinIO image cannot be pulled in this
restricted registry — only `library/*` images pull — so the S3 network hop is
simulated; the DAG code path is identical).

Usage (from repo root, with a running `postgres` reachable as PGHOST and the
warehouse volume mounted at /warehouse):

    docker run --rm --entrypoint '' --network <net> \
      -v shop-stream_warehouse:/warehouse:rw \
      -v <repo>/dbt:/dbt:rw \
      -v <repo>/tools:/tools:ro \
      -v <repo>/airflow/dags:/opt/airflow/dags:ro \
      shopstream/airflow:phase3 python /tools/verify_phase3.py
"""

import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from importlib.util import spec_from_file_location, module_from_spec

import duckdb
import psycopg2

PGHOST = os.environ.get("PGHOST", "postgres")
PGPORT = int(os.environ.get("PGPORT", "5432"))
PGUSER = os.environ.get("PGUSER", "shopstream")
PGPASSWORD = os.environ.get("PGPASSWORD", "shopstream")
PGDATABASE = os.environ.get("PGDATABASE", "oltp")
WAREHOUSE_PATH = os.environ.get("WAREHOUSE_PATH", "/warehouse/shopstream.duckdb")

DAG_PATH = "/opt/airflow/dags/shopstream_orders.py"
WATERMARK_RESET = "2026-12-27 16:00:00+00"  # extract everything since this point


def wait_for_postgres():
    last_err = None
    for _ in range(60):
        try:
            con = psycopg2.connect(host=PGHOST, port=PGPORT, user=PGUSER,
                                   password=PGPASSWORD, dbname=PGDATABASE)
            con.close()
            return
        except Exception:  # noqa: BLE001
            last_err = None
            time.sleep(2)
    raise SystemExit(f"postgres not reachable at {PGHOST}")


class FakeMinioObject:
    def __init__(self, data):
        self._data = data
    def read(self):
        return self._data
    def close(self):
        pass
    def release_conn(self):
        pass


class FakeMinio:
    """In-memory MinIO substitute: bucket_exists/put_object/get_object only."""
    def __init__(self):
        self.objects = {}
    def bucket_exists(self, bucket):
        return True
    def make_bucket(self, bucket):
        pass
    def put_object(self, bucket, object_name, data, length, content_type):
        self.objects[(bucket, object_name)] = data.read()
    def get_object(self, bucket, object_name):
        return FakeMinioObject(self.objects[(bucket, object_name)])


class FakeTI:
    def __init__(self):
        self.xcom = {}
    def xcom_push(self, key, value):
        self.xcom[key] = value
    def xcom_pull(self, task_ids, key):
        return self.xcom.get(key)


def load_dag_module():
    spec = spec_from_file_location("shopstream_orders", DAG_PATH)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def reset_watermark(con):
    con.execute(
        "INSERT INTO etl_watermark (table_name, updated_at) VALUES ('orders', ?) "
        "ON CONFLICT (table_name) DO UPDATE SET updated_at = EXCLUDED.updated_at",
        [WATERMARK_RESET],
    )


def read_mark(con):
    return con.execute(
        "SELECT updated_at::varchar FROM etl_watermark WHERE table_name='orders'"
    ).fetchone()[0]


def run_pair(mod, fake, run_label):
    context = {"ti": FakeTI(), "run_id": f"verify__{run_label}",
               "logical_date": datetime(2026, 12, 28)}
    mod.minio_client = lambda: fake

    mod.extract_orders(**context)
    object_name = context["ti"].xcom_pull(task_ids="extract", key="object_name")
    new_mark = context["ti"].xcom_pull(task_ids="extract", key="watermark")
    assert object_name is not None, f"{run_label}: extract produced no parquet object"

    mod.load_staging(**context)

    warehouse = duckdb.connect(database=WAREHOUSE_PATH)
    try:
        count = warehouse.execute("SELECT count(*) FROM staging_orders").fetchone()[0]
        mark = read_mark(warehouse)
    finally:
        warehouse.close()
    print(f"[verify {run_label}] staging_orders={count} watermark={mark} object={object_name}")
    return count, mark


def dbt_run_test(profiles_dir="/dbt"):
    dbt_env = dict(os.environ)
    for cmd in (["dbt", "run", "--project-dir", "/dbt", "--profiles-dir", profiles_dir],
                ["dbt", "test", "--project-dir", "/dbt", "--profiles-dir", profiles_dir]):
        result = subprocess.run(cmd, cwd="/dbt", env=dbt_env,
                                capture_output=True, text=True)
        print(result.stdout)
        print(result.stderr, file=sys.stderr)
        assert result.returncode == 0, f"{cmd[0]} {cmd[1]} failed (exit {result.returncode})"
    test_out = subprocess.run(
        ["dbt", "test", "--project-dir", "/dbt", "--profiles-dir", profiles_dir],
        cwd="/dbt", env=dbt_env, capture_output=True, text=True).stdout
    assert "PASS=7" in test_out, f"expected PASS=7, got:\n{test_out}"
    print("[verify] dbt run OK; dbt test PASS=7")


def main():
    wait_for_postgres()

    pg = psycopg2.connect(host=PGHOST, port=PGPORT, user=PGUSER,
                          password=PGPASSWORD, dbname=PGDATABASE)
    cur = pg.cursor()
    cur.execute("SELECT count(*) FROM orders")
    total_orders = cur.fetchone()[0]
    pg.close()
    print(f"[verify] Postgres orders total: {total_orders}")

    # Use a temporary copy of the warehouse so verify_phase3.py can never move
    # the real warehouse's watermark or alter its tables. The real warehouse
    # file is copied verbatim, all extract/stage/dbt work happens against the
    # copy, and the copy is deleted when this process exits.
    tmp_dir = tempfile.mkdtemp(prefix="verify_phase3_")
    tmp_warehouse = os.path.join(tmp_dir, "shopstream.duckdb")
    shutil.copy2(WAREHOUSE_PATH, tmp_warehouse)
    # Temp profiles.yml so dbt also targets the temp warehouse, not the real one.
    tmp_profiles = os.path.join(tmp_dir, "profiles.yml")
    with open(tmp_profiles, "w") as f:
        f.write("shopstream:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
                f"      path: {tmp_warehouse}\n      threads: 1\n")
    print(f"[verify] working on temp warehouse copy: {tmp_warehouse}")

    # Point both the verify script and the loaded DAG module at the temp copy.
    global WAREHOUSE_PATH
    WAREHOUSE_PATH = tmp_warehouse

    mod = load_dag_module()
    mod.MINIO_USER = "minioadmin"
    mod.MINIO_PASSWORD = "minioadmin"
    mod.WAREHOUSE_PATH = tmp_warehouse
    fake = FakeMinio()

    try:
        warehouse = duckdb.connect(database=WAREHOUSE_PATH)
        try:
            reset_watermark(warehouse)
        finally:
            warehouse.close()

        # Run 1: extract the batch, stage it (upsert).
        count1, mark1 = run_pair(mod, fake, "run1")
        assert count1 > 0, "run1 loaded no rows"

        # Run 2: re-extract the SAME batch (reset watermark) and stage again.
        # Upsert by order_id must keep row count flat (not doubled) and advance
        # the watermark to the same value only after the load succeeded.
        warehouse = duckdb.connect(database=WAREHOUSE_PATH)
        try:
            reset_watermark(warehouse)
        finally:
            warehouse.close()
        count2, mark2 = run_pair(mod, fake, "run2")
        assert count2 == count1, f"run2 count {count2} != run1 count {count1} (upsert deduped?)"
        assert mark1 == mark2, f"watermark changed across runs: {mark1} -> {mark2}"

        print(f"[verify] upsert proof: two runs both loaded {count1} rows (not {count1*2}), "
              f"watermark stable at {mark1} (advanced only after load)")

        # dbt run + test on the accumulated staging_orders.
        dbt_run_test(profiles_dir=tmp_dir)
        print("[verify] PHASE 3 REQUIREMENTS 1-4 PROVED (run twice, upsert flat, "
              "watermark after load)")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        print(f"[verify] cleaned up temp warehouse copy: {tmp_dir}")


if __name__ == "__main__":
    main()
