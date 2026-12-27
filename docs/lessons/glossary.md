# Glossary

- **HTAP (Hybrid Transactional/Analytical Processing):** running both small app queries and heavy reports on the same database.
- **Latency:** time one request takes, in milliseconds.
- **Mean:** average of many values.
- **OLAP (Online Analytical Processing):** workloads that scan and aggregate large data.
- **OLTP (Online Transaction Processing):** workloads that record and look up individual rows.
- **p50:** middle value after sorting request times.
- **p95:** value where 95% of requests are faster.
- **RPS (requests per second):** throughput.
- **Star schema:** a warehouse layout with fact tables and dimension tables.
- **Surrogate key:** a generated ID used as a primary key in a warehouse.
- **SCD Type 2:** keeping history of dimension changes as new rows.
- **Idempotent:** safe to run more than once with the same result.
- **Watermark:** a saved timestamp used to fetch only new/changed rows.
- **Throughput:** how much work completes per unit time.
