import io
import gzip
import json
import requests
import duckdb
import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from pendulum import datetime

MD_CONNECTION = "md:github_analytics"
DBT_PROJECT_DIR = "/usr/local/airflow/include/github_analytics"

# Accounts that are not human developers — filtered at ingestion
NON_HUMAN_ACTORS = {"web-flow", "ghost"}


@dag(
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    default_args={"retries": 2},
    tags=["github_trends"],
)
def github_archive_ingestion():

    @task
    def ingest_github_hour(logical_date=None):
        target_date = logical_date.subtract(hours=3)
        hour_str = target_date.strftime("%Y-%m-%d-%H")
        url = f"https://data.gharchive.org/{hour_str}.json.gz"
        source_id = f"{hour_str}.json.gz"

        con = duckdb.connect(MD_CONNECTION)

        con.execute("""
            CREATE TABLE IF NOT EXISTS raw_events (
                event_id      VARCHAR PRIMARY KEY,
                event_type    VARCHAR,
                actor_login   VARCHAR,
                repo_name     VARCHAR,
                created_at    TIMESTAMP,
                payload       VARCHAR,
                _source_file  VARCHAR,
                _loaded_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS raw_load_history (
                file_name  VARCHAR PRIMARY KEY,
                loaded_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        already_loaded = con.execute(
            "SELECT COUNT(*) FROM raw_load_history WHERE file_name = ?",
            [source_id]
        ).fetchone()[0]

        if already_loaded > 0:
            print(f"{source_id} already loaded. Skipping.")
            con.close()
            return

        print(f"Streaming: {url}")
        response = requests.get(url, stream=True)

        if response.status_code == 404:
            print(f"Hour {source_id} not available on GHArchive (404). Skipping.")
            con.close()
            return

        response.raise_for_status()

        buf = io.BytesIO()
        for chunk in response.iter_content(chunk_size=65536):
            buf.write(chunk)
        buf.seek(0)

        rows = []
        with gzip.open(buf, "rt", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue

                actor_login = event.get("actor", {}).get("login", "")

                if (
                    not actor_login
                    or actor_login.endswith("[bot]")
                    or actor_login in NON_HUMAN_ACTORS
                ):
                    continue

                rows.append({
                    "event_id":     event.get("id"),
                    "event_type":   event.get("type"),
                    "actor_login":  actor_login,
                    "repo_name":    event.get("repo", {}).get("name"),
                    "created_at":   event.get("created_at"),
                    "payload":      json.dumps(event.get("payload", {})),
                    "_source_file": source_id,
                })

        if not rows:
            print(f"No rows found for {source_id}")
            con.close()
            return

        df = pd.DataFrame(rows)
        del rows
        df["created_at"] = pd.to_datetime(df["created_at"])

        con.execute("""
            INSERT INTO raw_events (
                event_id, event_type, actor_login, repo_name,
                created_at, payload, _source_file
            )
            SELECT event_id, event_type, actor_login, repo_name,
                   created_at, payload, _source_file
            FROM df
            ON CONFLICT (event_id) DO NOTHING
        """)
        print(f"Inserted {len(df):,} rows for {source_id}")

        con.execute(
            "INSERT INTO raw_load_history (file_name) VALUES (?)",
            [source_id]
        )
        con.close()

    run_dbt = BashOperator(
        task_id="run_dbt",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --profiles-dir {DBT_PROJECT_DIR}",
    )

    ingest_github_hour() >> run_dbt


github_archive_ingestion()
