# File map

## Task → files index

| Task | Files |
|---|---|
| Phase 1 Foundations — Postgres OLTP | `generator/sql/01-schema.sql`, `docker-compose.yml` (postgres service) |
| Phase 1 Foundations — generator | `generator/main.py`, `generator/Dockerfile`, `generator/requirements.txt` |
| Phase 1 Foundations — load test | `loadtest/loadtest.py`, `loadtest/Dockerfile`, `loadtest/requirements.txt` |
| Phase 1 Foundations — docs | `docs/phase1.md`, `docs/lessons/01-foundations.md` |
| Phase 2 Modeling — DuckDB star schema | `tools/duckdb/run_star_schema.py`, `tools/duckdb/Dockerfile`, `tools/duckdb/requirements.txt` |
| Phase 2 Modeling — docs | `docs/phase2.md`, `docs/lessons/02-modeling.md` (untracked), `README.md` |
| Phase 3 Orchestration — Airflow DAG | `airflow/Dockerfile`,
  `airflow/dags/shopstream_orders.py`, `tools/verify_phase3.py`,
  `docker-compose.yml` (airflow service) |
| Phase 3 Orchestration — dbt | `dbt/dbt_project.yml`, `dbt/profiles.yml`,
  `dbt/models/staging/stg_orders.sql`, `dbt/models/staging/sources.yml`,
  `dbt/models/staging/schema.yml`, `dbt/models/marts/fct_order_revenue.sql` |
| Phase 3 Orchestration — docs | `docs/phase3.md`, `docs/lessons/03-orchestration.md` |
| Repo skeleton — compose, profiles, services | `docker-compose.yml` |
| Repo skeleton — config | `.env.example`, `.env` (gitignored), `.gitignore` |
| Repo skeleton — targets | `Makefile` |
| Repo docs — context | `docs/context.md` |
| Repo docs — phase log | `docs/history.md` |
| Repo docs — infrastructure log | `docs/infra-log.md` |
| Repo docs — file map | `docs/map.md` |

## Directory layout
```
shopstream/
  docker-compose.yml      all services, Compose profiles phase1..phase8
  .env.example            committed config template (no secrets committed)
  .env                    local secrets (gitignored)
  Makefile                (optional convenience; no make required — use `docker compose --profile phaseN up -d`, `docker compose down -v`, `docker compose logs -f <svc>`)
  README.md               this file + architecture diagram
  docs/
    context.md            project status, stack, working rules
    history.md            phase log (completed / remaining)
    infra-log.md          compose structure, images, volumes, verification
    map.md                task → files index
    phase1.md             phase 1 build/run/verify/5 questions
    phase2.md             phase 2 build/run/verify/5 questions
    phase3.md             phase 3 build/run/verify/5 questions
    lessons/
      00-start-here.md    what ShopStream is, problem, diagram, reading order
      01-foundations.md   phase 1 lesson (HTAP, latency, throughput, p50/p95)
      02-modeling.md      phase 2 lesson (star schema, surrogate key, SCD2)
      03-orchestration.md phase 3 lesson (watermark, Airflow, dbt)
      glossary.md         every technical term in plain sentences
  generator/              phase 1: schema + continuous order generator
  loadtest/               phase 1: HTAP load-test script
  airflow/dags/           phase 3 (implemented), phase 7 (pending)
  dbt/                    phase 3 (implemented), phase 7 (pending)
  spark/jobs/             phases 4, 6 (not implemented)
  streaming/consumer/     phase 5 (not implemented)
  quality/ge/             phase 7 (not implemented)
  superset/               phase 8 (not implemented)
  tools/duckdb/           phases 2, 8: DuckDB star schema builder
```

## Phases status
- phase1: complete (docs/phase1.md present; docs/lessons/01-foundations.md present)
- phase2: complete (implementation in tools/duckdb; docs/phase2.md present; docs/lessons/02-modeling.md present)
- phase3: complete (implementation in airflow/ + dbt/; docs/phase3.md present; committed on phase3-orchestration)
- phase4–phase8: not started (directories referenced in compose/README but empty)
