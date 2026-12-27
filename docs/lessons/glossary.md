# Glossary

Every technical term used in the lessons, in one or two plain sentences.

- **API (Application Programming Interface):** a way for one program to ask another program for data or actions.
- **Database:** an organized collection of data stored so programs can read and update it.
- **Postgres:** a free, open-source database program that stores data in tables.
- **Table:** a grid of rows and columns, like a spreadsheet, that holds one kind of thing (for example, all orders).
- **Row:** one line in a table, holding one record (for example, one order).
- **Column:** one vertical field in a table (for example, `status` or `total_cents`).
- **Primary key:** a column that uniquely identifies each row in a table.
- **Index:** a sorted copy of some columns that lets the database find rows fast without reading the whole table.
- **OLTP (Online Transaction Processing):** a database workload that records and looks up individual rows, usually many small operations at once.
- **OLAP (Online Analytical Processing):** a database workload that scans and aggregates large amounts of data for reports.
- **HTAP (Hybrid Transactional/Analytical Processing):** running both small app queries and heavy reports on the same database at the same time.
- **Latency:** the time one request takes, measured in milliseconds (ms).
- **Throughput (RPS):** how many requests complete per second.
- **Mean:** the average of a set of numbers.
- **p50:** the middle value after sorting request times from fastest to slowest; half of requests are faster, half are slower.
- **p95:** the value where 95% of requests are faster and only 5% are slower; it shows the slow tail.
- **DuckDB:** a free, open-source database file designed for analytics (OLAP).
- **Star schema:** a warehouse layout with one central fact table and small surrounding dimension tables.
- **Fact table:** the central table in a star schema that records events (for example, each order line).
- **Dimension table:** a small table in a star schema that describes things (for example, customers, products, dates).
- **Surrogate key:** a new ID created inside the warehouse, separate from the IDs in the source database.
- **SCD Type 2:** a way to keep history by saving a new row instead of overwriting when a dimension attribute changes.
- **Idempotent:** safe to run more than once with the same end result; no duplicate data.
- **Watermark:** a saved timestamp used to fetch only rows created or changed after that time.
- **Parquet:** a file format that stores data in columns, compact and fast for analytics.
- **MinIO:** a free, open-source program that acts like Amazon S3 for storing files locally.
- **Delta Lake:** a layer on top of Parquet files that supports updates, deletes, and time travel.
- **Airflow:** a free, open-source tool that schedules and runs a sequence of jobs (a DAG).
- **DAG (Directed Acyclic Graph):** a flow of tasks where each task can depend on earlier tasks, with no loops.
- **dbt (data build tool):** a free, open-source tool that transforms data using SQL.
- **Great Expectations:** a free, open-source tool that checks whether data matches expected rules.
- **Redpanda:** a free, open-source message broker, compatible with Kafka, that streams events between programs.
- **Debezium:** a free, open-source tool that reads database changes and streams them as events.
- **CDC (Change Data Capture):** capturing row inserts, updates, and deletes from a database as events.
- **Superset:** a free, open-source dashboard tool for visualizing data.
