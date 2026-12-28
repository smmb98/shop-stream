"""Phase 2 Modeling: Build a DuckDB star schema from Postgres OLTP data and
re-run the analytical report against it.

Why a star schema instead of querying Postgres directly?
  * Postgres is row-oriented, optimized for OLTP (point lookups, inserts,
    updates). The heavy analytical report (joins across all 5 tables +
    window functions) competes with app queries for I/O/CPU -- the HTAP
    contention we demonstrated in Phase 1.
  * DuckDB is column-oriented, optimized for OLAP. Scanning one column
    (e.g. revenue) doesn't touch unrelated columns, so the report runs
    faster and doesn't stall app queries.
  * A star schema (fact + dimensions) denormalizes data so the report is a
    simple join of one fact table to small dimension tables -- no recursive
    joins through a normalized schema.

Star schema design:
  * fact_order_items   -- grain: one row per order line (order_item_id)
  * dim_customer       -- SCD Type 2 (tracks customer attribute changes over
                          time: valid_from, valid_to, is_current)
  * dim_product        -- Type 1 (product attributes don't change often;
                          overwrite on change)
  * dim_date           -- pre-generated date dimension
  * Surrogate keys     -- customer_sk, product_sk, date_sk (auto-increment
                          integers, independent of Postgres primary keys)

The load is a full rebuild into a temporary file, swapped in only on success.
DuckDB reads Postgres directly, so rows never pass through Python.

Data flow:
  1. Read source tables from Postgres (customers, products, orders,
     order_items, payments).
  2. Build dim_date from order dates.
  3. Build dim_customer (SCD Type 2 initial load).
  4. Build dim_product.
  5. Build fact_order_items joining orders + order_items + products,
     resolving dimension surrogate keys.
  6. Run the analytical report against the star schema.
  7. Print results so you can compare with Phase 1's OLTP report.

Environment variables (see .env.example):
  PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE  -- Postgres connection
  WAREHOUSE_PATH                                  -- DuckDB file path
"""

import os

import duckdb

PGHOST = os.getenv("PGHOST", "postgres")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGUSER = os.getenv("PGUSER", "shopstream")
PGPASSWORD = os.getenv("PGPASSWORD", "shopstream")
PGDATABASE = os.getenv("PGDATABASE", "oltp")
WAREHOUSE_PATH = os.getenv("WAREHOUSE_PATH", "/warehouse/shopstream.duckdb")
BUILD_PATH = WAREHOUSE_PATH + ".build"

# Tables owned by Phase 3 that share the same DuckDB file. Phase 2 rebuilds
# the whole warehouse file (os.replace), so these must be copied into the new
# build file before it replaces the old one, or Phase 3's watermark and
# staging data are silently destroyed.
PHASE3_TABLES = ["etl_watermark", "staging_orders", "stg_orders", "fct_order_revenue"]

# One SQL statement per table. "src" is the attached Postgres database.
TABLES = {
    "dim_date": """
        SELECT row_number() OVER (ORDER BY d) AS date_sk, d AS date,
               year(d) AS year, month(d) AS month, day(d) AS day,
               dayname(d) AS day_name, week(d) AS week, quarter(d) AS quarter
        FROM (SELECT DISTINCT CAST(created_at AS DATE) AS d
              FROM src.public.orders WHERE created_at IS NOT NULL)
    """,
    "dim_customer": """
        SELECT row_number() OVER (ORDER BY customer_id) AS customer_sk,
               customer_id, first_name, last_name, email, city,
               CAST(created_at AS DATE) AS valid_from,
               CAST(NULL AS DATE) AS valid_to, TRUE AS is_current
        FROM src.public.customers
    """,
    "dim_product": """
        SELECT row_number() OVER (ORDER BY product_id) AS product_sk,
               product_id, sku, name, category, price_cents
        FROM src.public.products
    """,
    "fact_order_items": """
        SELECT oi.order_item_id AS fact_order_item_id, o.order_id,
               c.customer_sk, p.product_sk, d.date_sk, oi.order_item_id,
               oi.quantity, oi.unit_price_cents,
               CAST(oi.quantity AS BIGINT) * oi.unit_price_cents AS line_revenue_cents
        FROM src.public.order_items oi
        JOIN src.public.orders o ON o.order_id = oi.order_id
        JOIN dim_customer c ON c.customer_id = o.customer_id
        JOIN dim_product p ON p.product_id = oi.product_id
        JOIN dim_date d ON d.date = CAST(o.created_at AS DATE)
    """,
}


def remove_if_exists(path):
    if os.path.exists(path):
        os.remove(path)


def attach_postgres(con):
    con.execute("LOAD postgres")
    dsn = (f"host={PGHOST} port={PGPORT} user={PGUSER} "
           f"password={PGPASSWORD} dbname={PGDATABASE}")
    con.execute(f"ATTACH '{dsn}' AS src (TYPE postgres, READ_ONLY)")


def build_star_schema(con):
    # One transaction, so all tables come from the same moment in time
    # even while the generator keeps inserting.
    con.execute("BEGIN")
    for name, query in TABLES.items():
        print(f"[phase2] building {name}...", flush=True)
        con.execute(f"CREATE TABLE {name} AS {query}")
    con.execute("COMMIT")


def run_report(con):
    """Run the analytical report against the star schema.

    This mirrors Phase 1's report (revenue ranking per customer with window
    functions) but now joins the star schema instead of normalized OLTP
    tables. The query is simpler because dimensions are pre-joined via
    surrogate keys.

    Window functions:
      RANK()        -- customer's rank by total revenue (ties get same rank)
      PERCENT_RANK() -- customer's relative position (0 = lowest, 1 = highest)
    """
    sql = """
    WITH customer_revenue AS (
        SELECT
            dc.customer_sk,
            dc.customer_id,
            dc.first_name,
            dc.last_name,
            dc.city,
            SUM(f.line_revenue_cents) AS total_revenue_cents,
            COUNT(DISTINCT f.order_id) AS order_count
        FROM fact_order_items f
        JOIN dim_customer dc ON dc.customer_sk = f.customer_sk
        WHERE dc.is_current = TRUE
        GROUP BY dc.customer_sk, dc.customer_id, dc.first_name, dc.last_name, dc.city
    ),
    ranked AS (
        SELECT
            customer_id,
            first_name,
            last_name,
            city,
            total_revenue_cents,
            order_count,
            RANK() OVER (ORDER BY total_revenue_cents DESC) AS revenue_rank,
            PERCENT_RANK() OVER (ORDER BY total_revenue_cents DESC) AS revenue_pct_rank
        FROM customer_revenue
    )
    SELECT customer_id, first_name, last_name, city,
           total_revenue_cents, order_count,
           revenue_rank, revenue_pct_rank
    FROM ranked
    ORDER BY revenue_rank
    LIMIT 100;
    """
    result = con.execute(sql).fetchall()
    return result


def verify_row_counts(con):
    """Print row counts for every star schema table so the operator can
    confirm data loaded correctly."""
    for table in ["dim_date", "dim_customer", "dim_product", "fact_order_items"]:
        count = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        print(f"[phase2] {table}: {count} rows")


def preserve_phase3_tables(con):
    """Copy Phase 3's tables (watermark, staging, dbt models) from the old
    warehouse into the new build file so a Phase 2 rebuild never wipes them.
    Phase 2 owns the star schema; Phase 3 owns these tables and both share
    the same DuckDB file."""
    if not os.path.exists(WAREHOUSE_PATH):
        return
    con.execute(f"ATTACH '{WAREHOUSE_PATH}' AS old_wh (READ_ONLY)")
    try:
        for name in PHASE3_TABLES:
            exists = con.execute(
                "SELECT count(*) FROM information_schema.tables "
                "WHERE table_catalog = 'old_wh' AND table_name = ?",
                [name],
            ).fetchone()[0]
            if not exists:
                continue
            con.execute(
                f"CREATE TABLE IF NOT EXISTS {name} AS "
                f"SELECT * FROM old_wh.main.{name}"
            )
            print(f"[phase2] preserved Phase 3 table {name}", flush=True)
    finally:
        con.execute("DETACH old_wh")


def main():
    print("[phase2] starting DuckDB star schema build", flush=True)

    # Clear leftovers from an earlier failed run.
    remove_if_exists(BUILD_PATH)
    remove_if_exists(BUILD_PATH + ".wal")

    con = duckdb.connect(database=BUILD_PATH)
    attach_postgres(con)
    build_star_schema(con)
    verify_row_counts(con)

    print("\n[phase2] running analytical report against star schema...")
    rows = run_report(con)

    print(f"\n{'Customer':<10} {'Name':<20} {'City':<20} {'Revenue':<14} {'Orders':<10} {'Rank':<6} {'PctRank':<8}")
    print("-" * 95)
    for customer_id, first_name, last_name, city, revenue, orders, rank, pct in rows:
        name = f"{first_name} {last_name}"
        print(f"{customer_id:<10} {name:<20} {city or '-':<20} {revenue:<14} {orders:<10} {rank:<6} {pct:<8.4f}")

    con.close()

    # Publish: keep Phase 3's tables and watermark, then replace the warehouse
    # only after everything succeeded.
    publish = duckdb.connect(database=BUILD_PATH)
    try:
        preserve_phase3_tables(publish)
    finally:
        publish.close()
    remove_if_exists(WAREHOUSE_PATH + ".wal")
    os.replace(BUILD_PATH, WAREHOUSE_PATH)
    print("\n[phase2] done. Warehouse written to", WAREHOUSE_PATH)


if __name__ == "__main__":
    main()
