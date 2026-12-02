"""Shared helpers for loading ONS data into the local DuckDB raw layer."""

import logging
import os
import re
from pathlib import Path

import duckdb
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Override with ONS_DB_PATH (e.g. for tests); defaults to <project>/data/ons_data.duckdb,
# independently of the directory the script is executed from.
DB_PATH = Path(
    os.environ.get("ONS_DB_PATH", PROJECT_ROOT / "data" / "ons_data.duckdb")
)

RAW_SCHEMA = "raw"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)


def get_connection() -> duckdb.DuckDBPyConnection:
    """Open the project DuckDB database, creating the raw schema if needed."""

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(DB_PATH))
    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
    return conn


def normalize_column_name(column: object) -> str:
    """Lowercase snake_case: trims and replaces spaces and hyphens with '_'."""

    return re.sub(r"[\s\-]+", "_", str(column).strip()).lower()


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = [normalize_column_name(column) for column in df.columns]
    return df


def table_columns(
    conn: duckdb.DuckDBPyConnection, schema: str, table: str
) -> dict[str, str]:
    """Return {column_name: data_type} for an existing table (empty if missing)."""

    rows = conn.execute(
        """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = ? AND table_name = ?
        ORDER BY ordinal_position
        """,
        [schema, table],
    ).fetchall()
    return {name: data_type for name, data_type in rows}
