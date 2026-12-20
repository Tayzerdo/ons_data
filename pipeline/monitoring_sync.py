"""
Copy the monitoring tables and the current generation to Postgres, for Grafana.

DuckDB allows one process to open the database file while another writes, so
Grafana cannot query it while the pipeline runs. After every run (in the alert
check, pipeline/alerts.py) a few small tables are copied to the Postgres
database of the Grafana stack (grafana/docker-compose.yml), which Grafana reads
at any time:

    monitoring.pipeline_runs     monitoring.mon_pipeline_runs (one row per run)
    monitoring.pipeline_steps    monitoring.stg_ops_pipeline_runs (step executions)
    monitoring.dbt_results       monitoring.stg_ops_dbt_results (dbt node executions)
    monitoring.pipeline_issues   monitoring.mon_pipeline_issues
    monitoring.alerts            monitoring.mon_alerts
    monitoring.data_freshness    latest generation hour and sync time (one row)
    reporting.generation_current_map  reporting.rpt_generation_current_map
                                      (skipped when the location chain is not built)

Each table is replaced in one transaction, so Grafana never sees a half copy.
The copy uses DuckDB's postgres extension (no Python driver).

Off until MONITORING_DB_HOST is set (e.g. in .env). A failed sync (Postgres
down, Grafana stack not started) is logged and never fails the run.

    python -m pipeline.monitoring_sync      # copy now (e.g. after starting the stack)
"""

import logging
import os
import re
import sys
from datetime import UTC, datetime

from dotenv import load_dotenv

from ingestion.db import PROJECT_ROOT, get_connection

load_dotenv(PROJECT_ROOT / ".env")

logger = logging.getLogger("monitoring_sync")

# Postgres schema.table -> query on the DuckDB database
TABLES = {
    "monitoring.pipeline_runs": "SELECT * FROM monitoring.mon_pipeline_runs",
    "monitoring.pipeline_steps": "SELECT * FROM monitoring.stg_ops_pipeline_runs",
    "monitoring.dbt_results": "SELECT * FROM monitoring.stg_ops_dbt_results",
    "monitoring.pipeline_issues": "SELECT * FROM monitoring.mon_pipeline_issues",
    "monitoring.alerts": "SELECT * FROM monitoring.mon_alerts",
    # Generation hours are Brasília local time without a time zone (as published);
    # rpt_generation_current holds the latest one in a small table
    "monitoring.data_freshness": """
        SELECT
            max(dtm_latest_hour) AS dtm_latest_generation_hour,
            timezone('America/Sao_Paulo', max(dtm_latest_hour)) AS dtm_latest_generation_utc,
            now() AS dtm_synced
        FROM reporting.rpt_generation_current
    """,
    "reporting.generation_current_map": "SELECT * FROM reporting.rpt_generation_current_map",
}

# Built by the optional location chain (tag plant_location): copied when present
OPTIONAL_SOURCES = {
    "reporting.generation_current_map": ("reporting", "rpt_generation_current_map"),
}


def tables_to_copy(conn) -> dict[str, str]:
    """TABLES without the optional ones whose DuckDB source is not built."""

    tables = dict(TABLES)
    for table, (schema, name) in OPTIONAL_SOURCES.items():
        exists = conn.execute(
            "SELECT count(*) FROM duckdb_tables() WHERE schema_name = ? AND table_name = ?",
            [schema, name],
        ).fetchone()[0]
        if not exists:
            logger.info("Skipping %s: %s.%s is not built", table, schema, name)
            del tables[table]
    return tables


def connection_string() -> str | None:
    """libpq connection string from MONITORING_DB_*, or None when not configured."""

    host = os.environ.get("MONITORING_DB_HOST", "").strip()
    if not host:
        return None
    parts = {
        "host": host,
        "port": os.environ.get("MONITORING_DB_PORT", "").strip() or "5433",
        "dbname": os.environ.get("MONITORING_DB_NAME", "").strip() or "monitoring",
        "user": os.environ.get("MONITORING_DB_USER", "").strip() or "monitoring",
        "password": os.environ.get("MONITORING_DB_PASSWORD", "").strip() or "monitoring",
        "connect_timeout": "10",
    }
    return " ".join(f"{key}={value}" for key, value in parts.items())


def sync() -> bool:
    """Copy the tables to Postgres. Returns True when copied."""

    dsn = connection_string()
    if dsn is None:
        logger.debug("Monitoring sync not configured (MONITORING_DB_HOST)")
        return False

    started = datetime.now(UTC)
    conn = get_connection()
    try:
        conn.execute("INSTALL postgres")
        conn.execute("LOAD postgres")
        # ATTACH takes no parameters: quote the connection string as a literal
        literal = dsn.replace("'", "''")
        conn.execute(f"ATTACH '{literal}' AS pg (TYPE postgres)")
        tables = tables_to_copy(conn)
        for schema in sorted({table.split(".")[0] for table in tables}):
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS pg.{schema}")
        conn.execute("BEGIN TRANSACTION")
        for table, query in tables.items():
            conn.execute(f"DROP TABLE IF EXISTS pg.{table}")
            conn.execute(f"CREATE TABLE pg.{table} AS {query}")
        conn.execute("COMMIT")
    finally:
        conn.close()
    seconds = (datetime.now(UTC) - started).total_seconds()
    logger.info("%d tables copied to Postgres in %.1fs", len(tables), seconds)
    return True


def sync_safely() -> None:
    """sync(), logging instead of raising: monitoring must not fail a run."""

    try:
        sync()
    except Exception as error:
        # DuckDB repeats the connection string in its errors: hide the password
        message = re.sub(r"password=\S+", "password=***", str(error))
        logger.warning("Monitoring sync to Postgres failed: %s: %s", type(error).__name__, message)


def main() -> int:
    if connection_string() is None:
        print("Monitoring sync not configured: set MONITORING_DB_HOST (see .env.example).")
        return 1
    sync()
    print("Tables copied to Postgres.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
