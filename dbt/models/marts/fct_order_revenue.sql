-- Phase 3 mart: order-level revenue fact built on the staged orders.
select
    order_id,
    customer_id,
    status,
    total_cents as order_total_cents,
    cast(created_at as date) as order_date,
    updated_at
from {{ ref('stg_orders') }}
