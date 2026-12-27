# 00 — Start Here

## What ShopStream is

ShopStream is a small e-commerce data platform built as a teaching project.
It starts with a live Postgres database that receives orders, then moves that
data through a pipeline until it becomes dashboards.

## What problem it solves

A store needs two things at once:
- Fast app queries (look up an order, count a customer's orders).
- Slow heavy reports (revenue ranking across all orders).

Running both on the same database makes the app slow. ShopStream shows how to
split them: keep transactions in Postgres, move analytics to DuckDB.

## Whole system (text diagram)

```
Postgres (OLTP orders)  -->  Airflow extracts to MinIO (Parquet)
        |                              |
        | CDC (Debezium)                 -->  Spark cleans + sessions
        v                              v
  Redpanda (Kafka)  -->  Delta Lake (silver)  -->  DuckDB warehouse (gold)
                                                                  |
                                                                  v
                                                           Superset dashboards
```

Phases 3-8 are planned; only Phase 1 is built so far.

## Reading order

1. 00-start-here.md (this file)
2. 01-foundations.md
3. (later phases as they are built)
4. glossary.md (reference)
