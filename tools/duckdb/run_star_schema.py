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
import sys
from datetime import date, timedelta

import duckdb
import psycopg2

PGHOST = os.getenv("PGHOST", "postgres")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGUSER = os.getenv("PGUSER", "shopstream")
PGPASSWORD = os.getenv("PGPASSWORD", "shopstream")
PGDATABASE = os.getenv("PGDATABASE", "oltp")
WAREHOUSE_PATH = os.getenv("WAREHOUSE_PATH", "/warehouse/shopstream.duckdb")


def connect_postgres():
    """Block until Postgres accepts connections, then return a read-only cursor."""
    while True:
        try:
            conn = psycopg2.connect(
                host=PGHOST, port=PGPORT, user=PGUSER,
                password=PGPASSWORD, dbname=PGDATABASE,
            )
            conn.autocommit = True
            print(f"[phase2] connected to Postgres {PGHOST}:{PGPORT}/{PGDATABASE}")
            return conn
        except psycopg2.OperationalError as exc:
            print(f"[phase2] Postgres not ready ({exc}), retrying in 2s")
            import time
            time.sleep(2)


def fetch_source_data(pg_conn):
    """Pull all source tables from Postgres into Python lists of tuples.

    Why fetch into Python first? Because DuckDB can read from Python objects
    directly, and this keeps the script simple -- no need to install foreign
    data wrappers or set up Postgres-to-DuckDB replication for a demo.
    """
    cur = pg_conn.cursor()

    cur.execute("SELECT customer_id, first_name, last_name, email, city, created_at FROM customers")
    customers = cur.fetchall()

    cur.execute("SELECT product_id, sku, name, category, price_cents, created_at FROM products")
    products = cur.fetchall()

    cur.execute("SELECT order_id, customer_id, status, total_cents, created_at, updated_at FROM orders")
    orders = cur.fetchall()

    cur.execute("SELECT order_item_id, order_id, product_id, quantity, unit_price_cents FROM order_items")
    order_items = cur.fetchall()

    cur.execute("SELECT payment_id, order_id, amount_cents, status, created_at FROM payments")
    payments = cur.fetchall()

    cur.close()
    return customers, products, orders, order_items, payments


def build_date_dimension(orders):
    """Generate dim_date covering all dates present in the data.

    Why a date dimension? It enables time-based analysis (revenue by month,
    day of week, etc.) without computing date parts on the fly in every
    query. DuckDB can compute these, but pre-materializing them is standard
    data warehousing practice and makes the star schema self-contained.

    We extract dates from orders.created_at and use them to build the dim.
    """
    dates = set()
    for order in orders:
        created_at = order[4]  # orders.created_at
        if created_at:
            dates.add(created_at.date() if hasattr(created_at, "date") else created_at)

    if not dates:
        # Fallback: today's date if no orders yet
        dates = {date.today()}

    date_list = sorted(dates)
    rows = []
    sk = 1
    for d in date_list:
        rows.append((
            sk,
            d,
            d.year,
            d.month,
            d.day,
            d.strftime("%A"),  # day name
            d.isocalendar()[1],  # ISO week number
            (d.month - 1) // 3 + 1,  # quarter
        ))
        sk += 1

    return rows


def build_dim_customer(customers):
    """Build dim_customer as SCD Type 2 initial load.

    SCD Type 2 means: when a customer attribute changes, we don't overwrite
    the old row. Instead we close the old row (set valid_to, is_current=FALSE)
    and insert a new row (valid_from = now, is_current=TRUE). This preserves
    history -- we can answer "what was the customer's city when they placed
    this order?" even if they moved since.

    For the initial load, every customer gets one row:
      valid_from = created_at (when they first appeared)
      valid_to   = NULL (still current)
      is_current = TRUE
    """
    rows = []
    sk = 1
    for customer in customers:
        customer_id, first_name, last_name, email, city, created_at = customer
        valid_from = created_at.date() if hasattr(created_at, "date") else created_at
        rows.append((
            sk,           # customer_sk (surrogate key)
            customer_id,  # natural key from Postgres
            first_name,
            last_name,
            email,
            city,
            valid_from,
            None,         # valid_to (NULL = current)
            True,         # is_current
        ))
        sk += 1
    return rows


def build_dim_product(products):
    """Build dim_product as Type 1 (overwrite on change).

    Products rarely change attributes, and we don't need to track history
    for them in this demo. Type 1 means we just keep one row per product
    and update values in place if they change.
    """
    rows = []
    sk = 1
    for product in products:
        product_id, sku, name, category, price_cents, created_at = product
        rows.append((
            sk,           # product_sk (surrogate key)
            product_id,   # natural key
            sku,
            name,
            category,
            price_cents,
        ))
        sk += 1
    return rows


def build_fact_order_items(orders, order_items, customer_sk_map, product_sk_map, date_sk_map):
    """Build fact_order_items -- grain: one row per order line.

    This is the central fact table. Each row represents one line item on
    one order. We join:
      order_items       (grain: one row per line)
      orders            (to get customer_id, date)
      products          (to get product attributes)

    We resolve natural keys (customer_id, product_id, order date) to
    surrogate keys (customer_sk, product_sk, date_sk) using the maps built
    from the dimension tables.

    Denormalized fields stored directly on the fact for fast querying:
      quantity, unit_price_cents, line_revenue_cents
    """
    order_map = {o[0]: o for o in orders}
    rows = []
    fact_sk = 1
    for oi in order_items:
        order_item_id, order_id, product_id, quantity, unit_price_cents = oi

        # Find the parent order
        order = order_map.get(order_id)
        if order is None:
            continue  # orphan line item; skip

        _, customer_id, _, _, created_at, _ = order

        # Resolve surrogate keys
        customer_sk = customer_sk_map.get(customer_id)
        product_sk = product_sk_map.get(product_id)
        order_date = created_at.date() if hasattr(created_at, "date") else created_at
        date_sk = date_sk_map.get(order_date)

        if customer_sk is None or product_sk is None or date_sk is None:
            continue  # missing dimension; skip

        line_revenue = quantity * unit_price_cents

        rows.append((
            fact_sk,           # fact_order_item_id (surrogate key)
            order_id,          # natural key
            customer_sk,
            product_sk,
            date_sk,
            order_item_id,     # natural key from Postgres
            quantity,
            unit_price_cents,
            line_revenue,
        ))
        fact_sk += 1
    return rows


def create_star_schema(con):
    """Create all star schema tables in DuckDB.

    We use DuckDB's native SQL. Each table gets a comment explaining its
    purpose and grain.
    """
    con.execute("""
    CREATE TABLE IF NOT EXISTS dim_date (
        date_sk       INTEGER PRIMARY KEY,
        date          DATE NOT NULL,
        year          INTEGER,
        month         INTEGER,
        day           INTEGER,
        day_name      VARCHAR,
        week          INTEGER,
        quarter       INTEGER
    );
    """)

    con.execute("""
    CREATE TABLE IF NOT EXISTS dim_customer (
        customer_sk   INTEGER PRIMARY KEY,
        customer_id   INTEGER NOT NULL,
        first_name    VARCHAR,
        last_name     VARCHAR,
        email         VARCHAR,
        city          VARCHAR,
        valid_from    DATE NOT NULL,
        valid_to      DATE,
        is_current    BOOLEAN NOT NULL DEFAULT TRUE
    );
    """)

    con.execute("""
    CREATE TABLE IF NOT EXISTS dim_product (
        product_sk    INTEGER PRIMARY KEY,
        product_id    INTEGER NOT NULL,
        sku           VARCHAR,
        name          VARCHAR,
        category      VARCHAR,
        price_cents   INTEGER
    );
    """)

    con.execute("""
    CREATE TABLE IF NOT EXISTS fact_order_items (
        fact_order_item_id  INTEGER PRIMARY KEY,
        order_id            INTEGER NOT NULL,
        customer_sk         INTEGER NOT NULL REFERENCES dim_customer(customer_sk),
        product_sk          INTEGER NOT NULL REFERENCES dim_product(product_sk),
        date_sk             INTEGER NOT NULL REFERENCES dim_date(date_sk),
        order_item_id       INTEGER NOT NULL,
        quantity            INTEGER NOT NULL,
        unit_price_cents    INTEGER NOT NULL,
        line_revenue_cents  INTEGER NOT NULL
    );
    """)


def load_tables(con, date_rows, customer_rows, product_rows, fact_rows):
    """Insert data into all star schema tables.

    We use INSERT OR REPLACE so the script is idempotent -- running it
    multiple times produces the same result (important for Phase 3's
    idempotent DAG tasks).
    """
    if date_rows:
        con.executemany("INSERT OR REPLACE INTO dim_date VALUES (?, ?, ?, ?, ?, ?, ?, ?)", date_rows)
    if customer_rows:
        con.executemany("INSERT OR REPLACE INTO dim_customer VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", customer_rows)
    if product_rows:
        con.executemany("INSERT OR REPLACE INTO dim_product VALUES (?, ?, ?, ?, ?, ?)", product_rows)
    if fact_rows:
        con.executemany("INSERT OR REPLACE INTO fact_order_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", fact_rows)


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


def main():
    print("[phase2] starting DuckDB star schema build")

    pg_conn = connect_postgres()
    customers, products, orders, order_items, payments = fetch_source_data(pg_conn)
    pg_conn.close()

    print(f"[phase2] source data: {len(customers)} customers, {len(products)} products, "
          f"{len(orders)} orders, {len(order_items)} order items, {len(payments)} payments")

    # Build dimension lookup maps (natural key -> surrogate key)
    customer_rows = build_dim_customer(customers)
    customer_sk_map = {row[1]: row[0] for row in customer_rows}  # customer_id -> customer_sk

    product_rows = build_dim_product(products)
    product_sk_map = {row[1]: row[0] for row in product_rows}  # product_id -> product_sk

    date_rows = build_date_dimension(orders)
    date_sk_map = {row[1]: row[0] for row in date_rows}  # date -> date_sk

    fact_rows = build_fact_order_items(
        orders, order_items, customer_sk_map, product_sk_map, date_sk_map
    )

    print(f"[phase2] built dimensions: {len(customer_rows)} customers, "
          f"{len(product_rows)} products, {len(date_rows)} dates, "
          f"{len(fact_rows)} fact rows")

    # Create/open the DuckDB warehouse file
    # WAREHOUSE_PATH points to the shared Docker volume so Phase 3, 6, 8 can
    # read the same file. DuckDB is single-writer -- only one process should
    # write to this file at a time (documented in Phase 8).
    con = duckdb.connect(database=WAREHOUSE_PATH)

    create_star_schema(con)
    load_tables(con, date_rows, customer_rows, product_rows, fact_rows)
    verify_row_counts(con)

    print("\n[phase2] running analytical report against star schema...")
    rows = run_report(con)

    print(f"\n{'Customer':<10} {'Name':<20} {'City':<20} {'Revenue':<12} {'Orders':<8} {'Rank':<6} {'PctRank':<8}")
    print("-" * 90)
    for row in rows:
        customer_id, first_name, last_name, city, revenue, order_count, rank, pct_rank = row
        name = f"{first_name} {last_name}"
        print(f"{customer_id:<10} {name:<20} {city:<20} {revenue:<12} {order_count:<8} {rank:<6} {pct_rank:<8.4f}")

    con.close()
    print("\n[phase2] done. Warehouse written to", WAREHOUSE_PATH)


if __name__ == "__main__":
    main()
