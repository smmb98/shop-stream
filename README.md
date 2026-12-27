# ShopStream

End-to-end e-commerce analytics platform running entirely locally with Docker
Compose and free, open-source tools. Built as a data-engineering portfolio
project across 8 phases.

## Stack

- Postgres (source OLTP)
- Python + Faker (generators)
- MinIO (S3-compatible lake)
- DuckDB (warehouse)
- dbt with dbt-duckdb
- Airflow (LocalExecutor)
- PySpark
- Redpanda + Debezium (CDC streaming)
- Delta Lake
- dbt tests + Great Expectations
- Apache Superset (custom image with duckdb-engine)

## Repository layout

```
shopstream/
  docker-compose.yml      all services, Compose profiles phase1..phase8
  .env.example            committed config template (no secrets committed)
  Makefile                make up-phaseN / down / logs / reset
  README.md               this file + architecture diagram
  docs/
    phaseN.md             per-phase build/run/verify/5-questions
  generator/              phase 1: schema + continuous order generator
  loadtest/               phase 1: HTAP load-test script
  airflow/dags/           phases 3, 7
  dbt/                    phases 3, 7
  spark/jobs/             phases 4, 6
  streaming/consumer/     phase 5
  quality/ge/             phase 7
  superset/               phase 8
  tools/duckdb/           phases 2, 8
```

## Architecture

```mermaid
flowchart TD
    subgraph Phase1_OLTP["Phase 1 — OLTP source"]
        P[(Postgres 15.4)]:::db
        G["Generator (Python + Faker)"]:::app
        L["Load test (app queries + report)"]:::app
    end

    subgraph Phase2_DuckDB["Phase 2 — DuckDB warehouse"]
        D[(DuckDB file)]:::db
    end

    subgraph Phase3_Orch["Phase 3 — Airflow orchestration"]
        A["Airflow DAG (LocalExecutor)"]:::orch
        M[("MinIO raw/ Parquet")]:::lake
        B["dbt run + test"]:::transform
    end

    subgraph Phase4_Spark["Phase 4 — Spark clickstream"]
        CG["Clickstream generator"]:::app
        SP["PySpark clean / sessionize"]:::spark
        MP[("Parquet partitioned")]:::lake
    end

    subgraph Phase5_CDC["Phase 5 — CDC streaming"]
        PR["Postgres logical replication"]:::db
        DB["Debezium"]:::stream
        RP[("Redpanda")]:::stream
        CC["CDC consumer → raw/cdc/"]:::app
    end

    subgraph Phase6_Lake["Phase 6 — Delta Lakehouse"]
        DL[("Delta silver tables")]:::lake
    end

    subgraph Phase7_Quality["Phase 7 — Quality gates"]
        GE["Great Expectations"]:::quality
        DT["dbt tests + freshness"]:::quality
    end

    subgraph Phase8_Serving["Phase 8 — Superset serving"]
        S[Superset]:::serve
    end

    G --> P
    L --> P
    P -.->|watermark extract| M
    M -.->|staging| B
    B -.->|gold| D
    D -.->|read-only| S
    PR --> DB --> RP --> CC --> M
    CG --> SP --> MP
    MP -.-> DL
    DL -.-> D

    classDef db fill:#e1f5e1,stroke:#2e7d32
    classDef app fill:#e3f2fd,stroke:#1565c0
    classDef lake fill:#fff3e0,stroke:#ef6c00
    classDef orch fill:#f3e5f5,stroke:#7b1fa2
    classDef transform fill:#e8f5e9,stroke:#388e3c
    classDef spark fill:#ffebee,stroke:#c62828
    classDef stream fill:#fce4ec,stroke:#ad1457
    classDef quality fill:#ede7f6,stroke:#5e35b1
    classDef serve fill:#e0f7fa,stroke:#00838f
```

## Profiles

Every service carries a Compose profile (`phase1` ... `phase8`), so only the
containers a phase needs are started:

| Phase | Services | Approx. memory |
|---|---|---|
| 1 Foundations | postgres, generator, loadtest | ~2 GB |
| 2 Modeling | postgres, duckdb | ~2 GB |
| 3 Orchestration | postgres, minio, airflow | ~4 GB |
| 4 Spark | minio, spark-master, spark-worker | ~4 GB |
| 5 Streaming | postgres, redpanda, debezium, minio, cdc-consumer | ~5 GB |
| 6 Lakehouse | minio, spark-master, spark-worker | ~4 GB |
| 7 Quality | postgres, minio, airflow, great-expectations | ~4 GB |
| 8 Serving | duckdb, superset | ~2 GB |

Total single-phase usage stays well under the 12 GB cap. No phase runs all
services at once.

## Getting started

All commands below use **only `docker compose`** (no `make` required — the
Makefile is optional convenience wrappers around the same commands).

```bash
# 1. Create .env from the committed template (never commit .env)
cp .env.example .env

# 2. Start Phase 1 (postgres + generator + loadtest), detached
docker compose --profile phase1 up -d

# 3. Watch the generator insert orders and update statuses
docker compose --profile phase1 logs -f generator

# 4. In another terminal: run the load test (prints before/during latency)
docker compose --profile phase1 run --rm loadtest

# 5. Check container status
docker compose --profile phase1 ps

# 6. Query data from the host (needs psql, or use the container)
docker compose exec postgres psql -U shopstream -d oltp \
  -c "SELECT count(*) FROM orders; SELECT status, count(*) FROM orders GROUP BY status;"

# 7. Tear down (stop, remove containers, keep volumes)
docker compose --profile phase1 down

# 8. Tear down and wipe all data
docker compose --profile phase1 down -v
```

### Phase 2 (DuckDB star schema)

```bash
# Start Phase 2 (postgres for data source + duckdb worker)
docker compose --profile phase2 up -d

# Build the star schema and run the report (exits after printing results)
docker compose --profile phase2 run --rm duckdb

# Tear down
docker compose --profile phase2 down -v
```

### Phase 3 (Airflow orchestration)

```bash
# 1. Create .env from the committed template
cp .env.example .env

# 2. Start Phase 3 (postgres + minio + airflow), detached
docker compose --profile phase3 up -d

# 3. Watch Airflow migrate the metadata DB and start the scheduler
docker compose --profile phase3 logs -f airflow

# 4. Trigger the DAG (from another shell)
docker compose --profile phase3 exec airflow \
  airflow dags trigger --dag-id shopstream_orders_pipeline

# 5. Watch the DAG run (extract -> stage -> dbt run -> dbt test)
docker compose --profile phase3 logs -f airflow

# 6. Teardown + wipe volumes (clean slate)
docker compose --profile phase3 down -v
```

### Every phase (N = 1..8)

```bash
docker compose --profile phaseN up -d      # start services for phase N
docker compose --profile phaseN logs -f    # stream logs
docker compose --profile phaseN run --rm <service>   # run a one-shot job
docker compose --profile phaseN down -v    # teardown + wipe volumes
```

### Optional Makefile convenience

If GNU `make` is installed, these are shortcuts for the same commands:

```bash
make up-phase1      # == docker compose --profile phase1 up -d
make logs generator # == docker compose --profile phase1 logs -f generator
make down           # == docker compose down -v --remove-orphans
make reset          # == make down
```

## Verification per phase

Each phase has `docs/phaseN.md` with: what was built, how to run it, how to
verify it, and 5 questions you should be able to answer about it.

## Working rules

- One phase at a time; one commit per phase on `dev`/feature branches, never
  `main`.
- Pin every image tag and package version — never `:latest`.
- Config through `.env` with committed `.env.example`; no secrets in git.
- Healthchecks + `depends_on: condition: service_healthy` for startup order.
- Free and open-source only.
