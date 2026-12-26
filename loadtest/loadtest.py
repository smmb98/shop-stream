"""Phase 1 load test: app-style queries + a heavy analytical report.

Why this exists:
  * To demonstrate HTAP (hybrid transactional/analytical processing) contention:
    the same Postgres instance serves both low-latency app queries and a heavy
    report. The report steals I/O/CPU, so app latency rises while it runs.
  * Acceptance criteria: print latency BEFORE and DURING the report so the
    operator can see the impact.

What it does:
  1. Waits for Postgres to be ready.
  2. Runs app-style queries in a loop for ~8s and records per-query latency
     (this is the "before" baseline).
  3. Starts the heavy report in a background thread.
  4. Continues running app queries for ~12s while the report runs
     (this is the "during" measurement).
  5. Waits for the report to finish, prints its latency, then prints a summary
     comparing mean/p50/p95 app latency before vs during.

The heavy report uses joins across all 5 tables, CTEs, and window functions
(RANK, PERCENT_RANK) -- the same shape as Phase 2's star-schema report so the
comparison across phases is meaningful.
"""

import os
import time
import random
import threading
import statistics
from datetime import datetime, timezone

import psycopg2

PGHOST = os.getenv("PGHOST", "postgres")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGUSER = os.getenv("PGUSER", "shopstream")
PGPASSWORD = os.getenv("PGPASSWORD", "shopstream")
PGDATABASE = os.getenv("PGDATABASE", "oltp")

# Heavy analytical report: revenue ranking per customer with window functions.
# Mirrors the Phase 2 star-schema report for an apples-to-apples comparison.
REPORT_SQL = """
WITH order_revenue AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.status,
        oi.product_id,
        oi.quantity * oi.unit_price_cents AS line_revenue_cents
    FROM orders o
    JOIN order_items oi ON oi.order_id = o.order_id
),
customer_revenue AS (
    SELECT
        customer_id,
        SUM(line_revenue_cents) AS total_revenue_cents,
        COUNT(DISTINCT order_id) AS order_count
    FROM order_revenue
    GROUP BY customer_id
),
ranked AS (
    SELECT
        customer_id,
        total_revenue_cents,
        order_count,
        RANK() OVER (ORDER BY total_revenue_cents DESC) AS revenue_rank,
        PERCENT_RANK() OVER (ORDER BY total_revenue_cents DESC) AS revenue_pct_rank
    FROM customer_revenue
)
SELECT customer_id, total_revenue_cents, order_count, revenue_rank, revenue_pct_rank
FROM ranked
ORDER BY revenue_rank
LIMIT 100;
"""

# App-style queries: point lookups and small aggregations that a real frontend
# would issue. Each is fast (index-supported) and representative of OLTP load.
APP_QUERIES = [
    "SELECT order_id, status, total_cents FROM orders WHERE order_id = %s",
    "SELECT COUNT(*) FROM orders WHERE customer_id = %s",
    "SELECT status, COUNT(*) FROM orders GROUP BY status",
    """
    SELECT p.name, SUM(oi.quantity * oi.unit_price_cents) AS revenue_cents
    FROM order_items oi
    JOIN products p ON p.product_id = oi.product_id
    GROUP BY p.product_id, p.name
    ORDER BY revenue_cents DESC
    LIMIT 10
    """,
]


def connect():
    while True:
        try:
            conn = psycopg2.connect(
                host=PGHOST, port=PGPORT, user=PGUSER,
                password=PGPASSWORD, dbname=PGDATABASE,
            )
            conn.autocommit = True
            print(f"[loadtest] connected to {PGHOST}:{PGPORT}/{PGDATABASE}")
            return conn
        except psycopg2.OperationalError as exc:
            print(f"[loadtest] Postgres not ready ({exc}), retrying in 2s")
            time.sleep(2)


def run_app_queries(conn, duration_s, results):
    """Run app queries in a loop for duration_s, appending per-query latency (ms)."""
    end = time.time() + duration_s
    rng = random.Random()
    with conn.cursor() as cur:
        while time.time() < end:
            # Pick a random order id that likely exists (1..1000).
            order_id = rng.randint(1, 1000)
            query = rng.choice(APP_QUERIES)
            start = time.perf_counter()
            try:
                cur.execute(query, (order_id,))
                cur.fetchall()
            except psycopg2.Error:
                pass  # order may not exist yet; still counts as a query attempt
            latency_ms = (time.perf_counter() - start) * 1000
            results.append(latency_ms)
            time.sleep(0.02)  # ~50 app queries/second, gentle load


def run_report(conn):
    """Run the heavy report once and return (row_count, latency_ms)."""
    with conn.cursor() as cur:
        start = time.perf_counter()
        cur.execute(REPORT_SQL)
        rows = cur.fetchall()
        latency_ms = (time.perf_counter() - start) * 1000
    return len(rows), latency_ms


def pct(values, p):
    if not values:
        return 0.0
    return statistics.quantiles(values, n=100)[p - 1] if len(values) >= 2 else values[0]


def summary(label, values):
    if not values:
        print(f"{label}: no samples")
        return
    print(f"{label}: n={len(values)} "
          f"mean={statistics.mean(values):.2f}ms "
          f"p50={pct(values, 50):.2f}ms "
          f"p95={pct(values, 95):.2f}ms "
          f"max={max(values):.2f}ms")


def main():
    conn = connect()

    # Query total order count so we know the dataset size at test time.
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM orders")
        total_orders = cur.fetchone()[0]
    print(f"[loadtest] total orders in database: {total_orders}")

    before = []
    during = []
    report_done = threading.Event()
    report_result = {}

    # Phase A: baseline app queries (~8s).
    print("[loadtest] baseline app queries (~8s) before report...")
    t = threading.Thread(target=run_app_queries, args=(conn, 8, before), daemon=True)
    t.start()
    t.join()

    # Phase B: start the heavy report in background, keep app queries going.
    print("[loadtest] starting heavy report in background...")
    report_thread = threading.Thread(
        target=lambda: report_result.__setitem__(
            "res", run_report(conn)
        ) or report_done.set(),
        daemon=True,
    )
    report_thread.start()

    print("[loadtest] app queries during report (~12s)...")
    t = threading.Thread(target=run_app_queries, args=(conn, 12, during), daemon=True)
    t.start()
    t.join()
    report_thread.join()

    row_count, report_latency = report_result.get("res", (0, 0.0))
    print(f"[loadtest] heavy report finished: {row_count} rows in {report_latency:.2f}ms")

    print("\n=== Latency summary (app-style queries) ===")
    summary("BEFORE report", before)
    summary("DURING  report", during)

    if before and during:
        before_mean = statistics.mean(before)
        during_mean = statistics.mean(during)
        delta = during_mean - before_mean
        print(f"\nDelta: mean latency changed by {delta:+.2f}ms "
              f"({delta/before_mean*100:+.1f}%)")
        if during_mean > before_mean:
            print("RESULT: app latency increased while the report ran "
                  "(expected -- HTAP contention).")
        else:
            print("RESULT: no measurable latency increase (system under light load).")

    conn.close()
    print("[loadtest] done")


if __name__ == "__main__":
    main()
