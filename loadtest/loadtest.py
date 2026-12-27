"""Phase 1 load test: app-style queries + a heavy analytical report.

Why this exists:
  * To demonstrate HTAP (hybrid transactional/analytical processing) contention:
    the same Postgres instance serves both low-latency app queries and a heavy
    report. The report steals I/O/CPU, so app latency rises while it runs.
  * Acceptance criteria: print latency BEFORE and DURING the report so the
    operator can see the impact.

What it does:
  1. Waits for Postgres to be ready.
  2. Runs EXPLAIN ANALYZE on every app query.
  3. Warms up for 10s.
  4. Runs app-style queries in a loop for 60s and records per-query latency
     (this is the "before" baseline).
  5. Starts the heavy report in a background loop on its own connection.
  6. Continues running app queries for 60s while the report runs
     (this is the "during" measurement).
  7. Stops the report, prints its run count and mean latency, then prints a
     summary comparing per-query-type p50/p95 and requests/sec before vs during.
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

# App-style queries: each is (name, sql). Params are generated per query below.
APP_QUERIES = [
    ("order_lookup", "SELECT order_id, status, total_cents FROM orders WHERE order_id = %s"),
    ("customer_order_count", "SELECT COUNT(*) FROM orders WHERE customer_id = %s"),
    ("status_mix", "SELECT status, COUNT(*) FROM orders GROUP BY status"),
    ("product_revenue", """
    SELECT p.name, SUM(oi.quantity * oi.unit_price_cents) AS revenue_cents
    FROM order_items oi
    JOIN products p ON p.product_id = oi.product_id
    GROUP BY p.product_id, p.name
    ORDER BY revenue_cents DESC
    LIMIT 10
    """),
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


def params_for(name):
    rng = random.Random()
    if name == "order_lookup":
        return (rng.randint(1, 1000),)
    if name == "customer_order_count":
        return (rng.randint(1, 5),)
    return None


def explain_app_queries(conn):
    """Run EXPLAIN ANALYZE for every app query and print the plan."""
    print("\n=== EXPLAIN ANALYZE (app queries) ===")
    for name, sql in APP_QUERIES:
        p = params_for(name)
        with conn.cursor() as cur:
            cur.execute("EXPLAIN ANALYZE " + sql, p) if p else cur.execute("EXPLAIN ANALYZE " + sql)
            plan = "\n".join(r[0] for r in cur.fetchall())
        print(f"\n-- {name} --\n{plan}")


def run_app_queries(conn, duration_s, latencies, counts):
    """Run app queries in a loop for duration_s, recording per-query latency (ms)."""
    end = time.time() + duration_s
    while time.time() < end:
        name, sql = random.choice(APP_QUERIES)
        p = params_for(name)
        start = time.perf_counter()
        try:
            with conn.cursor() as cur:
                if p:
                    cur.execute(sql, p)
                else:
                    cur.execute(sql)
                cur.fetchall()
        except psycopg2.Error:
            pass  # order may not exist yet; still counts as a query attempt
        latency_ms = (time.perf_counter() - start) * 1000
        latencies.append((name, latency_ms))
        counts[name] = counts.get(name, 0) + 1


def run_report_loop(conn, stop_event, result):
    """Run the heavy report repeatedly on its own connection until stop_event."""
    latencies = []
    rows_last = 0
    with conn.cursor() as cur:
        while not stop_event.is_set():
            start = time.perf_counter()
            cur.execute(REPORT_SQL)
            rows = cur.fetchall()
            latencies.append((time.perf_counter() - start) * 1000)
            rows_last = len(rows)
    result["count"] = len(latencies)
    result["rows"] = rows_last
    result["mean_ms"] = statistics.mean(latencies) if latencies else 0.0


def pct(values, p):
    if not values:
        return 0.0
    if len(values) < 2:
        return values[0]
    return statistics.quantiles(values, n=100)[p - 1]


def summarize(label, latencies, duration_s):
    print(f"\n=== {label}: {duration_s}s ===")
    by_type = {}
    for name, ms in latencies:
        by_type.setdefault(name, []).append(ms)
    total = len(latencies)
    print(f"requests: {total}  rps: {total / duration_s:.2f}")
    for name, vals in by_type.items():
        print(f"  {name}: n={len(vals)} rps={len(vals)/duration_s:.2f} "
              f"p50={pct(vals, 50):.2f}ms p95={pct(vals, 95):.2f}ms "
              f"mean={statistics.mean(vals):.2f}ms")


def main():
    conn = connect()

    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM orders")
        total_orders = cur.fetchone()[0]
    print(f"[loadtest] total orders in database: {total_orders}")

    explain_app_queries(conn)

    # Warm-up: 10s, discarded.
    print("\n[loadtest] warm-up (10s)...")
    warm_latencies = []
    warm_counts = {}
    run_app_queries(conn, 10, warm_latencies, warm_counts)

    before_latencies = []
    before_counts = {}
    print("\n[loadtest] baseline app queries (60s) before report...")
    t = threading.Thread(target=run_app_queries, args=(conn, 60, before_latencies, before_counts), daemon=True)
    t.start()
    t.join()

    # Report on its own connection.
    report_conn = connect()
    report_stop = threading.Event()
    report_result = {}
    report_thread = threading.Thread(target=run_report_loop, args=(report_conn, report_stop, report_result), daemon=True)
    report_thread.start()

    during_latencies = []
    during_counts = {}
    print("\n[loadtest] app queries during report (60s)...")
    t = threading.Thread(target=run_app_queries, args=(conn, 60, during_latencies, during_counts), daemon=True)
    t.start()
    t.join()

    report_stop.set()
    report_thread.join()
    report_conn.close()

    print(f"\n[loadtest] heavy report loop: {report_result.get('count', 0)} runs, "
          f"last {report_result.get('rows', 0)} rows, "
          f"mean {report_result.get('mean_ms', 0.0):.2f}ms")

    summarize("BEFORE report", before_latencies, 60)
    summarize("DURING report", during_latencies, 60)

    conn.close()
    print("\n[loadtest] done")


if __name__ == "__main__":
    main()
