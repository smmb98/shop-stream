# 01 — Foundations (Phase 1)

## 1. The problem

A store's Postgres database receives new orders every few seconds. We want to
measure how a heavy report slows down normal app queries on the same database.
Example: with 1.67 million orders, a revenue-by-product report takes about 605ms
while a single order lookup takes 0.05ms.

## 2. Concepts

- **OLTP (Online Transaction Processing):** the database that records live
  orders. It handles many small writes and lookups.
- **Latency:** time one request takes, measured in milliseconds (ms).
- **Mean:** average of many request times.
- **p50:** the middle value when you sort all request times. Half are faster,
  half are slower.
- **p95:** the value where 95% of requests are faster. It shows tail slowness.
- **Throughput (RPS):** requests per second.
- **HTAP (Hybrid Transactional/Analytical Processing):** running both app
  queries and heavy reports on the same database.

Example sort for p50/p95: times [2, 5, 5, 8, 20] ms. p50 = 5 (middle).
p95 is near the top, about 20.

## 3. What we built

- Postgres 15.4 with tables customers, products, orders, order_items, payments.
- A Python generator (generator/main.py) that inserts orders every cycle.
- A load test (loadtest/loadtest.py) that runs app queries and a heavy report.
- Indexes in generator/sql/01-schema.sql split by access pattern.

## 4. Data flow

```
generator inserts orders  -->  Postgres tables  -->  loadtest reads them
```

## 5. Commands

```
docker compose --profile phase1 up -d --build
docker compose --profile phase1 logs -f generator
docker compose --profile phase1 run --rm loadtest
```

Expect generator lines like "cycle 1: inserted 500 new orders".

## 6. Results

At 1,673,001 orders:
- Throughput fell from 8.40 RPS (before) to 6.28 RPS (during): about -25%.
- Heavy report mean: 2413.26ms over 25 runs.
- order_lookup p50 stayed ~0.30ms; product_revenue p50 rose to ~403ms.

## 7. What we learned

Running heavy reports on the OLTP database slows app queries. This motivates
moving analytics to a separate warehouse (Phase 2).

## 8. Check questions

1. What is p50? (middle sorted value)
2. What is p95? (95% faster than this)
3. What does HTAP mean? (both transactions and analytics on one DB)
4. Why did throughput fall during the report? (shared DB contention)
5. Which query stayed fast? (order_lookup via primary key)

Answers: 1 middle value; 2 tail threshold; 3 hybrid processing; 4 contention; 5 order_lookup.
