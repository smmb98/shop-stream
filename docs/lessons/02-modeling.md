# 02 — Modeling (Phase 2)

## 1. The problem

Postgres stores orders in normalized tables and is row-oriented. The heavy
report joins five tables and scans millions of rows. That competes with app
queries (HTAP contention). We need a separate, analytics-friendly copy.

## 2. Concepts

- **Star schema:** one central fact table (order lines) plus small dimension
  tables (customer, product, date).
- **Surrogate key:** a new ID created in the warehouse, separate from Postgres IDs.
- **SCD Type 2:** keep old customer rows when attributes change, so history
  is preserved.
- **Idempotent:** running the build again gives the same result (INSERT OR REPLACE).

## 3. What we built

- tools/duckdb/run_star_schema.py builds a DuckDB file at WAREHOUSE_PATH.
- Tables: dim_date, dim_customer, dim_product, fact_order_items.
- Star schema report mirrors Phase 1 report but joins fact to dimensions.

## 4. Data flow

```
Postgres tables -> Python fetch -> build dimensions -> DuckDB fact -> report
```

## 5. Commands

```
docker compose --profile phase2 run --rm duckdb
```

First output line: "[phase2] starting DuckDB star schema build".

## 6. Results

Run against 2,589,940 orders (5,178,129 order items). Star schema row counts:
- dim_date: 4 rows
- dim_customer: 5 rows
- dim_product: 5 rows
- fact_order_items: 5,178,129 rows

Report (revenue ranking per customer):
- David Pham: 953,512,900,000 revenue, 519,431 orders, rank 1
- Bob Tran: 948,671,980,000, 517,403, rank 2
- Emma Vo: 948,504,120,000, 517,536, rank 3
- Alice Nguyen: 948,261,610,000, 518,506, rank 4
- Chloe Le: 944,226,200,000, 517,064, rank 5

## 7. What we learned

Moving analytics to a column-oriented warehouse removes load from OLTP. The
star schema makes the report a simple fact-to-dimension join.

## 8. Check questions

1. What is a star schema? (fact + dimensions)
2. What is a surrogate key? (warehouse-generated ID)
3. What is SCD Type 2? (keep history rows)
4. Why DuckDB? (column-oriented OLAP)
5. What makes the build idempotent? (INSERT OR REPLACE)

Answers: 1 fact+dimensions; 2 new ID; 3 history; 4 column store; 5 upsert.
