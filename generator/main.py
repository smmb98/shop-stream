"""Phase 1 generator: continuously inserts orders AND updates order status.

Why a generator instead of static seed data?
  * Phase 3 (Airflow) extracts by `updated_at` watermark, so we need orders
    whose `updated_at` keeps changing over time.
  * Phase 5 (Debezium CDC) needs a live source of row changes to stream.
  * A running system is more realistic for a load test (Phase 1 acceptance).

Behavior every cycle:
  1. Insert GEN_ORDERS_PER_CYCLE new orders, each with 1-3 order_items and a
     payment. New orders start as status='pending' with created_at=updated_at=now.
  2. Every GEN_STATUS_UPDATE_CYCLES cycles, sweep a batch of existing orders
     forward one status step (pending -> processing -> shipped -> delivered /
     cancelled) and bump updated_at. This simulates real order fulfillment.

Environment variables (see .env.example):
  PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE  -- Postgres connection
  GEN_INTERVAL_SECONDS    -- seconds between cycles (default 5)
  GEN_ORDERS_PER_CYCLE    -- new orders per cycle (default 3)
  GEN_STATUS_UPDATE_CYCLES-- cycles between status sweeps (default 6)
"""

import os
import time
import random
from datetime import datetime, timezone

import psycopg2
from faker import Faker

fake = Faker()

# Read config with sensible defaults so the container runs out of the box.
PGHOST = os.getenv("PGHOST", "postgres")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGUSER = os.getenv("PGUSER", "shopstream")
PGPASSWORD = os.getenv("PGPASSWORD", "shopstream")
PGDATABASE = os.getenv("PGDATABASE", "oltp")
INTERVAL = float(os.getenv("GEN_INTERVAL_SECONDS", "5"))
ORDERS_PER_CYCLE = int(os.getenv("GEN_ORDERS_PER_CYCLE", "3"))
STATUS_UPDATE_CYCLES = int(os.getenv("GEN_STATUS_UPDATE_CYCLES", "6"))

# Forward-only status lifecycle. Each step moves an order one stage closer to
# terminal (delivered/cancelled). This is what Debezium will capture as UPDATE
# events in Phase 5.
STATUS_STEPS = [
    ("pending", "processing"),
    ("processing", "shipped"),
    ("shipped", "delivered"),
    ("shipped", "cancelled"),
]


def connect():
    """Block until Postgres accepts connections, then return a connection."""
    while True:
        try:
            conn = psycopg2.connect(
                host=PGHOST, port=PGPORT, user=PGUSER,
                password=PGPASSWORD, dbname=PGDATABASE,
            )
            conn.autocommit = False
            print(f"[generator] connected to {PGHOST}:{PGPORT}/{PGDATABASE}")
            return conn
        except psycopg2.OperationalError as exc:
            print(f"[generator] Postgres not ready ({exc}), retrying in 2s")
            time.sleep(2)


def insert_order(conn, fake):
    """Insert one order + 1-3 order_items + a payment.

    Returns nothing. We commit per order so a partial cycle still leaves valid
    rows visible to concurrent readers (and to Phase 3's watermark extract).
    """
    with conn.cursor() as cur:
        # Pick an existing customer and product at random.
        cur.execute("SELECT customer_id FROM customers ORDER BY random() LIMIT 1")
        customer_id = cur.fetchone()[0]

        cur.execute("SELECT product_id, price_cents FROM products ORDER BY random() LIMIT 1")
        product_id, price_cents = cur.fetchone()

        now = datetime.now(timezone.utc)

        # Insert the order.
        cur.execute(
            """
            INSERT INTO orders (customer_id, status, total_cents, created_at, updated_at)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING order_id
            """,
            (customer_id, "pending", 0, now, now),
        )
        order_id = cur.fetchone()[0]

        total = 0
        # 1-3 line items per order.
        for _ in range(random.randint(1, 3)):
            quantity = random.randint(1, 3)
            cur.execute(
                """
                INSERT INTO order_items (order_id, product_id, quantity, unit_price_cents)
                VALUES (%s, %s, %s, %s)
                """,
                (order_id, product_id, quantity, price_cents),
            )
            total += quantity * price_cents

        # Store the computed total on the order (denormalized for fast app reads).
        cur.execute(
            "UPDATE orders SET total_cents = %s WHERE order_id = %s",
            (total, order_id),
        )

        # Payment attempt (mostly succeeded, rare failed/refunded).
        pay_status = random.choices(
            ["succeeded", "failed", "refunded"],
            weights=[0.9, 0.08, 0.02],
        )[0]
        cur.execute(
            """
            INSERT INTO payments (order_id, amount_cents, status, created_at)
            VALUES (%s, %s, %s, %s)
            """,
            (order_id, total, pay_status, now),
        )

    conn.commit()
    return order_id


def sweep_statuses(conn):
    """Advance a batch of non-terminal orders one status step.

    Why bump updated_at here? Because Phase 3 extracts rows WHERE updated_at >
    watermark. Without updating updated_at on status changes, those rows would
    never be re-extracted after their initial insert.
    """
    with conn.cursor() as cur:
        # Find orders that are not yet terminal and eligible to advance.
        cur.execute(
            """
            SELECT order_id, status FROM orders
            WHERE status IN ('pending', 'processing', 'shipped')
            ORDER BY updated_at ASC
            LIMIT 20
            """
        )
        rows = cur.fetchall()

    for order_id, status in rows:
        # Pick a forward step from the current status.
        next_statuses = [ns for s, ns in STATUS_STEPS if s == status]
        if not next_statuses:
            continue
        next_status = random.choice(next_statuses)
        now = datetime.now(timezone.utc)

        with conn.cursor() as cur:
            cur.execute(
                "UPDATE orders SET status = %s, updated_at = %s WHERE order_id = %s",
                (next_status, now, order_id),
            )
    conn.commit()
    print(f"[generator] status sweep advanced {len(rows)} orders")


def main():
    conn = connect()
    cycle = 0
    print(f"[generator] starting: {ORDERS_PER_CYCLE} orders/cycle, "
          f"status sweep every {STATUS_UPDATE_CYCLES} cycles, "
          f"interval {INTERVAL}s")

    try:
        while True:
            cycle += 1
            inserted = 0
            for _ in range(ORDERS_PER_CYCLE):
                try:
                    insert_order(conn, fake)
                    inserted += 1
                except psycopg2.Error as exc:
                    print(f"[generator] insert failed ({exc}), reconnecting")
                    conn = connect()
            print(f"[generator] cycle {cycle}: inserted {inserted} new orders "
                  f"(target {ORDERS_PER_CYCLE})")

            if cycle % STATUS_UPDATE_CYCLES == 0:
                try:
                    sweep_statuses(conn)
                except psycopg2.Error as exc:
                    print(f"[generator] sweep failed ({exc}), reconnecting")
                    conn = connect()

            time.sleep(INTERVAL)
    except KeyboardInterrupt:
        print("[generator] shutting down")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
