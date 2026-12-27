-- Phase 3 staging model: clean copy of the incrementally extracted orders.
-- Source: `staging_orders` table loaded into DuckDB by the Airflow `stage`
-- task from the Parquet file in MinIO `raw/orders/`.
select
    order_id,
    customer_id,
    status,
    total_cents,
    created_at,
    updated_at
from {{ source('raw', 'staging_orders') }}
