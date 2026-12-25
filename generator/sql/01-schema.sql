-- Phase 1 schema: OLTP e-commerce tables for ShopStream.
--
-- Why these tables: customers/products/orders/order_items/payments is the
-- canonical minimal e-commerce model. It lets us demonstrate:
--   * app-style queries (lookup an order, revenue by product, status mix)
--   * a heavy analytical report (joins, CTEs, window functions)
--   * a watermark column (orders.updated_at) for Phase 3 incremental extract
--   * order status transitions over time (CDC-friendly in Phase 5)

-- Run once at Postgres startup via /docker-entrypoint-initdb.d/01-schema.sql.

DROP TABLE IF EXISTS payments;
DROP TABLE IF EXISTS order_items;
DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS products;
DROP TABLE IF EXISTS customers;

-- customers: dimension of buyers. One row per customer.
CREATE TABLE customers (
    customer_id   SERIAL PRIMARY KEY,
    first_name    VARCHAR(50) NOT NULL,
    last_name     VARCHAR(50) NOT NULL,
    email         VARCHAR(255) NOT NULL UNIQUE,
    city          VARCHAR(100),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- products: dimension of items for sale.
CREATE TABLE products (
    product_id    SERIAL PRIMARY KEY,
    sku           VARCHAR(50) NOT NULL UNIQUE,
    name          VARCHAR(200) NOT NULL,
    category      VARCHAR(100),
    price_cents   INTEGER NOT NULL CHECK (price_cents >= 0),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- orders: one row per order. updated_at is the CDC watermark.
CREATE TABLE orders (
    order_id      SERIAL PRIMARY KEY,
    customer_id   INTEGER NOT NULL REFERENCES customers(customer_id),
    status        VARCHAR(20) NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending','processing','shipped','delivered','cancelled')),
    total_cents   INTEGER NOT NULL DEFAULT 0 CHECK (total_cents >= 0),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- order_items: grain = one row per order line (matches Phase 2 fact grain).
CREATE TABLE order_items (
    order_item_id SERIAL PRIMARY KEY,
    order_id      INTEGER NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    product_id    INTEGER NOT NULL REFERENCES products(product_id),
    quantity      INTEGER NOT NULL CHECK (quantity >= 1),
    unit_price_cents INTEGER NOT NULL CHECK (unit_price_cents >= 0)
);

-- payments: one row per payment attempt.
CREATE TABLE payments (
    payment_id    SERIAL PRIMARY KEY,
    order_id      INTEGER NOT NULL REFERENCES orders(order_id),
    amount_cents  INTEGER NOT NULL CHECK (amount_cents >= 0),
    status        VARCHAR(20) NOT NULL DEFAULT 'succeeded'
                  CHECK (status IN ('succeeded','failed','refunded')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for app-style queries (point lookups, status mix).
CREATE INDEX idx_orders_customer ON orders(customer_id);
CREATE INDEX idx_orders_status   ON orders(status);
CREATE INDEX idx_orders_updated  ON orders(updated_at);       -- Phase 3 watermark
CREATE INDEX idx_order_items_order ON order_items(order_id);
CREATE INDEX idx_payments_order  ON payments(order_id);

-- Indexes for the heavy analytical report (joins across all tables).
CREATE INDEX idx_order_items_product ON order_items(product_id);
CREATE INDEX idx_payments_created    ON payments(created_at);

-- Seed a small reference set so the generator has real customers/products.
INSERT INTO customers (first_name, last_name, email, city) VALUES
    ('Alice',  'Nguyen',   'alice.nguyen@example.com',   'Ho Chi Minh City'),
    ('Bob',    'Tran',     'bob.tran@example.com',       'Hanoi'),
    ('Chloe',  'Le',       'chloe.le@example.com',       'Da Nang'),
    ('David',  'Pham',     'david.pham@example.com',     'Ho Chi Minh City'),
    ('Emma',   'Vo',       'emma.vo@example.com',        'Hanoi');

INSERT INTO products (sku, name, category, price_cents) VALUES
    ('SKU-001', 'Wireless Mouse',   'Electronics', 250000),
    ('SKU-002', 'Mechanical Keyboard','Electronics', 1200000),
    ('SKU-003', 'USB-C Hub',        'Electronics', 450000),
    ('SKU-004', 'Notebook',         'Stationery',  40000),
    ('SKU-005', 'Desk Lamp',        'Home',        350000);
