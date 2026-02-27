# 📊 GitHub Analytics Pipeline

> An end-to-end data engineering pipeline that ingests public GitHub activity from [GHArchive](https://www.gharchive.org/), transforms it through a medallion architecture in MotherDuck, and serves live analytics dashboards via Metabase.

---

## Overview

The pipeline runs every hour, pulling raw GitHub events — pushes, pull requests, stars, and issues — directly into a cloud data warehouse with no manual steps and no intermediate files written to disk. Bot activity is filtered at the point of ingestion, before any data enters the warehouse, keeping all downstream models and dashboards clean.

---

## Architecture

```
GHArchive
(hourly .json.gz)
      │
      │  streamed into memory — no disk writes
      ▼
┌──────────────────────────────────────┐
│  Airflow DAG  (hourly)               │
│                                      │
│  ingest_github_hour                  │
│  ├─ stream .json.gz into BytesIO     │
│  ├─ filter bots at parse time        │
│  ├─ bulk insert → MotherDuck         │
│  └─ ON CONFLICT DO NOTHING           │
│                                      │
│  run_dbt                             │
│  └─ rebuilds all silver + gold       │
└──────────────────────────────────────┘
      │
      ▼
┌──────────────────────────────────────┐
│  MotherDuck  (md:github_analytics)   │
│                                      │
│  Bronze                              │
│  ├── raw_events       (primary key)  │
│  └── raw_load_history (idempotency)  │
│                                      │
│  Silver  (views)                     │
│  ├── stg_github_events               │
│  ├── silver_push_events              │
│  ├── silver_pr_events                │
│  ├── silver_issue_events             │
│  └── silver_watch_events             │
│                                      │
│  Gold  (pre-aggregated tables)       │
│  ├── gold_repo_activity_daily        │
│  ├── gold_trending_repos             │
│  └── gold_developer_activity_daily   │
└──────────────────────────────────────┘
      │
      │  live queries — no cache
      ▼
┌──────────────────────────────────────┐
│  Metabase  (localhost:3001)          │
│  Dashboards on gold tables           │
└──────────────────────────────────────┘
```

---

## Tech Stack

| Layer | Tool | Notes |
|---|---|---|
| Orchestration | Apache Airflow (Astronomer) | Schedules and runs the pipeline hourly |
| Storage | MotherDuck (cloud DuckDB) | Hosts all bronze, silver, and gold layers |
| Transformation | dbt + dbt-duckdb | Builds and tests the medallion models |
| Visualisation | Metabase | Live dashboards on top of gold tables |
| Source | GHArchive | Public GitHub event archive (hourly .json.gz) |

---

## Project Structure

```
├── dags/
│   └── github_ingestion.py        # Airflow DAG — ingest + dbt
├── include/
│   └── github_analytics/          # dbt project
│       ├── models/
│       │   ├── staging/
│       │   └── marts/
│       │       ├── silver/
│       │       └── gold/
│       ├── dbt_project.yml
│       └── profiles.yml
├── metabase/
│   ├── Dockerfile                 # Metabase image with DuckDB driver
│   ├── docker-compose.yml
│   └── setup.py                   # Programmatic Metabase configuration
├── tests/
│   └── dags/
│       └── test_dag_example.py    # DAG integrity tests
├── Dockerfile                     # Airflow runtime image
└── requirements.txt
```

---

## Prerequisites

Before you begin, make sure you have:

- [Astronomer CLI](https://www.astronomer.io/docs/astro/cli/install-cli) installed
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) running
- A [MotherDuck](https://motherduck.com/) account and service token

---

## Setup

### 1. Configure environment

Create a `.env` file in the project root:

```env
MOTHERDUCK_TOKEN=your_motherduck_token
MB_ADMIN_EMAIL=your@email.com
MB_ADMIN_PASSWORD=your_password
```

This file is gitignored — never commit it.

### 2. Start Airflow

```bash
astro dev start
```

Airflow UI → `http://localhost:8080`

### 3. Run the pipeline

Trigger the `github_archive_ingestion` DAG from the Airflow UI. It ingests the latest hour of GitHub events and runs dbt automatically.

### 4. Start Metabase

```bash
cd metabase && docker compose up -d
cd .. && python metabase/setup.py
```

Metabase UI → `http://localhost:3001`

The setup script creates the admin account, connects MotherDuck, and syncs the schema — no manual steps needed. It is safe to re-run.

![Metabase Dashboard](assets/metabase%20viz.png)

---

## Data Models

### Bronze
| Table | Description |
|---|---|
| `raw_events` | One row per GitHub event — `event_id` is the primary key, deduplication via `ON CONFLICT DO NOTHING` |
| `raw_load_history` | Tracks which hourly files have been loaded — prevents re-ingestion on retry |

### Silver (views)
| Model | Description |
|---|---|
| `stg_github_events` | Cleaned staging layer — casts types, renames columns |
| `silver_push_events` | Push events with branch name and head commit SHA |
| `silver_pr_events` | Pull request events with action, PR number, and merge status |
| `silver_issue_events` | Issue events with issue number and state |
| `silver_watch_events` | Star events (WatchEvent) |

### Gold (tables — pre-aggregated for Metabase)
| Model | Description |
|---|---|
| `gold_repo_activity_daily` | Daily rollup per repository: pushes, PRs, stars, comments |
| `gold_trending_repos` | Lifetime leaderboard — total activity per repository |
| `gold_developer_activity_daily` | Daily contributions per human developer |

---

## Key Design Decisions

**Bot filtering at ingestion** — actors with a `[bot]` suffix, `web-flow`, `ghost`, or empty login are dropped at parse time. Zero bot data enters any layer.

**No disk writes** — GHArchive files are streamed into a `BytesIO` buffer in memory, decompressed, and parsed line-by-line. Nothing touches the filesystem.

**Idempotent ingestion** — `event_id VARCHAR PRIMARY KEY` + `ON CONFLICT DO NOTHING` makes every task run safe to retry without producing duplicates.

**dbt after every load** — gold tables are fully rebuilt as `TABLE` after each hourly ingest, so dashboards always reflect the latest data.

**Programmatic Metabase setup** — `metabase/setup.py` handles first-time configuration via the Metabase API: creates the admin account, connects MotherDuck, and triggers a schema sync.

---

## License

MIT — free to use, modify, and distribute.
