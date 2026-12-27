# 00 — Start Here

Welcome to ShopStream. This lesson teaches you what the project is, what
problem it solves, and how to read the rest of the lessons. No data engineering
background is assumed.

## What ShopStream is

ShopStream is a teaching project. It is an e-commerce data platform that runs
entirely on your own computer using Docker Compose and free, open-source tools.

It starts with a live database (Postgres) that receives customer orders, then
moves that data through a series of steps until it becomes dashboards you can
explore. There are eight phases, and each phase adds one piece of a real data
engineering pipeline.

## What problem it solves

An online store has two kinds of work hitting the same database:

1. **App queries** — small, fast questions like "what is the status of order
   #123?" or "how many orders did customer Alice place?"
2. **Heavy reports** — slow, big questions like "rank all customers by total
   revenue over the last year."

If both run on the same database at the same time, the heavy report steals
memory and CPU from the app queries, and the app feels slow. This is called
HTAP (Hybrid Transactional/Analytical Processing) — running transactions and
analytics on one database.

ShopStream demonstrates this problem in Phase 1, then shows how to solve it by
copying data into a separate analytics database (DuckDB) built for heavy reports,
leaving the live database free for app queries.

## Whole system (text diagram)

```
Phase 1                          Phase 2                          Phase 3
Postgres (OLTP orders)  -->  DuckDB warehouse (star schema)  -->  Airflow extracts to MinIO (Parquet)
 generator inserts                     |                                    |
 loadtest measures                     | CDC (Debezium)                     -->  Spark cleans + sessions
                                        v                                    v
                                 Redpanda (Kafka)  -->  Delta Lake (silver)  -->  DuckDB warehouse (gold)
                                                                                      |
                                                                                      v
                                                                               Superset dashboards
```

- Postgres is the live source of orders (OLTP).
- DuckDB is the analytics warehouse (OLAP).
- Airflow moves data on a schedule.
- MinIO stores raw files (Parquet).
- Redpanda and Debezium stream database changes in real time.
- Spark cleans clickstream events.
- Delta Lake stores tables with history.
- Superset builds dashboards.

## What is built so far

- **Phase 1** — Foundations: Postgres with orders, a generator that keeps adding
  orders, and a load test that measures app speed before and during a heavy
  report. **Built and verified.**
- **Phase 2** — Modeling: a DuckDB star schema copied from Postgres. **Built.**
- **Phases 3–8** — Planned only; not built yet.

## Reading order

1. `00-start-here.md` — this file. Read first.
2. `01-foundations.md` — Phase 1: the HTAP problem and the load test results.
3. `02-modeling.md` — Phase 2: the DuckDB star schema.
4. `glossary.md` — look up any term you do not recognize.
5. Later phases as they are built.

## How the lessons are written

Each phase lesson follows the same eight parts:

1. **The problem** — a concrete ShopStream example.
2. **Concepts** — each term explained in plain words, with an everyday
   comparison and real numbers.
3. **What we built** — the actual files and tools, and why each one.
4. **How data flows** — a simple text diagram.
5. **Commands** — what to type and what output to expect.
6. **Results** — every column of every number explained before interpreting.
7. **What we learned** — the takeaway.
8. **Five check questions** — with answers at the bottom.

If a term is new, check `glossary.md`. Every bold term is defined there.
