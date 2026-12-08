"""
Export the dashboard tables to CSV files for Tableau.

Use this when Tableau cannot connect to DuckDB directly (no "Other Databases
(JDBC)" connector, e.g. in a free edition). Every Tableau edition reads text
files. See dashboards/README.md.

    python dashboards/export_for_tableau.py

Writes dashboards/data/<table>.csv (git-ignored). The database is opened
read-only, so it does not block anything else; re-run after each pipeline run
and refresh the data sources in Tableau. Timestamps with a time zone (the run
log) are converted to Brasília local time, like the rest of the data.
"""

import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.db import DB_PATH  # noqa: E402

OUTPUT_DIR = PROJECT_ROOT / "dashboards" / "data"
LOCAL_TIME_ZONE = "America/Sao_Paulo"

# The models of the dashboard exposures (models/exposures.yml)
TABLES = [
    "reporting.rpt_generation_current",
    "reporting.rpt_generation_mix_daily",
    "reporting.rpt_plant_locations",
    "monitoring.mon_pipeline_runs",
    "monitoring.mon_pipeline_issues",
    "monitoring.mon_alerts",
]


def select_list(con: duckdb.DuckDBPyConnection, table: str) -> str:
    schema, name = table.split(".")
    columns = con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        [schema, name],
    ).fetchall()
    if not columns:
        raise SystemExit(f"{table} not found: run the pipeline (dbt build) first")
    return ", ".join(
        f"cast(timezone('{LOCAL_TIME_ZONE}', {column}) as timestamp) as {column}"
        if data_type == "TIMESTAMP WITH TIME ZONE"
        else column
        for column, data_type in columns
    )


def main() -> int:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        for table in TABLES:
            path = OUTPUT_DIR / f"{table.split('.')[1]}.csv"
            con.execute(
                f"COPY (SELECT {select_list(con, table)} FROM {table}) TO '{path}' (HEADER)"
            )
            rows = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            size_mb = path.stat().st_size / 1e6
            print(f"{path.relative_to(PROJECT_ROOT)}: {rows:,} rows, {size_mb:.1f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
