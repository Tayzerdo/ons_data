"""
Incremental ingestion of ONS "Geração por Usina em Base Horária" into raw.generation.

Each source file is loaded independently (bounded memory) and tracked in
raw.ingestion_control by its S3 ETag. On each run only new files, or files
whose ETag changed (historical files re-published by ONS), are downloaded; the
rows previously loaded from that file are replaced atomically.

Usage:
    python -m ingestion.extract_generation              # incremental
    python -m ingestion.extract_generation --dry-run    # show what would load
    python -m ingestion.extract_generation --full-refresh
"""

import argparse
import logging
from datetime import UTC, datetime

import duckdb
import pandas as pd

from ingestion.db import (
    RAW_SCHEMA,
    get_connection,
    normalize_columns,
    table_columns,
)
from ingestion.ons_s3 import list_files
from pipeline.run_log import Step, track_step

logger = logging.getLogger("extract_generation")

DATASET = "geracao_usina_2_ho"
ONS_PREFIX = f"dataset/{DATASET}"

TABLE = "generation"
CONTROL_TABLE = "ingestion_control"

# Columns documented in DicionarioDados_GeracaoPorUsina (v1.2). The raw layer keeps
# source values as text (except the timestamp) so nothing is lost before staging.
SOURCE_COLUMNS = {
    "din_instante": "TIMESTAMP",
    "id_subsistema": "VARCHAR",
    "nom_subsistema": "VARCHAR",
    "id_estado": "VARCHAR",
    "nom_estado": "VARCHAR",
    "cod_modalidadeoperacao": "VARCHAR",
    "nom_tipousina": "VARCHAR",
    "nom_tipocombustivel": "VARCHAR",
    "nom_usina": "VARCHAR",
    "id_ons": "VARCHAR",
    "ceg": "VARCHAR",
    "val_geracao": "VARCHAR",
}

METADATA_COLUMNS = {
    "source_file": "VARCHAR",
    "source_etag": "VARCHAR",
    "source_last_modified": "TIMESTAMP WITH TIME ZONE",
    "source_loaded_at": "TIMESTAMP WITH TIME ZONE",
}


def ensure_tables(conn: duckdb.DuckDBPyConnection) -> None:
    """Create raw.generation and the control table, adding new metadata columns."""

    columns_ddl = ",\n".join(
        f'"{name}" {data_type}'
        for name, data_type in {**SOURCE_COLUMNS, **METADATA_COLUMNS}.items()
    )
    conn.execute(f"CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{TABLE} (\n{columns_ddl}\n)")

    for name, data_type in METADATA_COLUMNS.items():
        conn.execute(
            f'ALTER TABLE {RAW_SCHEMA}.{TABLE} ADD COLUMN IF NOT EXISTS "{name}" {data_type}'
        )

    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{CONTROL_TABLE} (
            dataset VARCHAR NOT NULL,
            file_name VARCHAR NOT NULL,
            s3_key VARCHAR,
            etag VARCHAR NOT NULL,
            size BIGINT,
            last_modified TIMESTAMP WITH TIME ZONE,
            row_count BIGINT,
            loaded_at TIMESTAMP WITH TIME ZONE,
            PRIMARY KEY (dataset, file_name)
        )
        """
    )


def bootstrap_control(conn: duckdb.DuckDBPyConnection) -> None:
    """
    Seed the control table from data already present in raw.generation.

    Tables loaded before the control table existed carry source_file/source_etag
    per row, so unchanged files are not downloaded again after the migration.
    """

    already_tracked = conn.execute(
        f"SELECT count(*) FROM {RAW_SCHEMA}.{CONTROL_TABLE} WHERE dataset = ?",
        [DATASET],
    ).fetchone()[0]

    if already_tracked:
        return

    inserted = conn.execute(
        f"""
        INSERT INTO {RAW_SCHEMA}.{CONTROL_TABLE}
        SELECT
            ? AS dataset,
            source_file AS file_name,
            ? || '/' || source_file AS s3_key,
            any_value(source_etag) AS etag,
            NULL AS size,
            max(source_last_modified) AS last_modified,
            count(*) AS row_count,
            coalesce(max(source_loaded_at), current_timestamp) AS loaded_at
        FROM {RAW_SCHEMA}.{TABLE}
        WHERE source_file IS NOT NULL AND source_etag IS NOT NULL
        GROUP BY source_file
        """,
        [DATASET, ONS_PREFIX],
    ).fetchone()

    if inserted and inserted[0]:
        logger.info("Bootstrapped control table with %s files", inserted[0])


def plan_loads(conn: duckdb.DuckDBPyConnection, files: pd.DataFrame) -> pd.DataFrame:
    """Return the files that are new or whose ETag changed since the last load."""

    loaded = conn.execute(
        f"""
        SELECT file_name, etag AS loaded_etag
        FROM {RAW_SCHEMA}.{CONTROL_TABLE}
        WHERE dataset = ?
        """,
        [DATASET],
    ).df()

    merged = files.merge(loaded, on="file_name", how="left")

    removed = set(loaded["file_name"]) - set(files["file_name"])
    if removed:
        # Not deleted automatically: an incomplete S3 listing must never wipe data.
        logger.warning(
            "Files loaded before but no longer listed in S3 (kept in raw): %s",
            sorted(removed),
        )

    to_load = merged[merged["loaded_etag"] != merged["etag"]]
    return to_load.drop(columns="loaded_etag").reset_index(drop=True)


def add_new_source_columns(conn: duckdb.DuckDBPyConnection, df: pd.DataFrame) -> dict[str, str]:
    """Add columns the source started publishing (as VARCHAR) instead of dropping them."""

    existing = table_columns(conn, RAW_SCHEMA, TABLE)

    for column in df.columns:
        if column not in existing:
            logger.warning("New source column '%s' added to raw.%s", column, TABLE)
            conn.execute(f'ALTER TABLE {RAW_SCHEMA}.{TABLE} ADD COLUMN "{column}" VARCHAR')

    return table_columns(conn, RAW_SCHEMA, TABLE)


def load_file(conn: duckdb.DuckDBPyConnection, file: pd.Series) -> int:
    """Download one source file and replace its rows in raw.generation atomically."""

    logger.info("Downloading %s", file["file_name"])

    df = normalize_columns(pd.read_parquet(file["url"]))

    df["source_file"] = file["file_name"]
    df["source_etag"] = file["etag"]
    df["source_last_modified"] = file["last_modified"]
    df["source_loaded_at"] = datetime.now(UTC)

    target_columns = add_new_source_columns(conn, df)

    # Files from different periods do not always share column types (or even
    # columns): cast every value to the raw table type and fill missing ones.
    select_list = ",\n".join(
        f'CAST("{name}" AS {data_type})' if name in df.columns else "NULL"
        for name, data_type in target_columns.items()
    )
    column_list = ", ".join(f'"{name}"' for name in target_columns)

    conn.register("file_df", df)

    try:
        conn.begin()
        conn.execute(
            f"DELETE FROM {RAW_SCHEMA}.{TABLE} WHERE source_file = ?",
            [file["file_name"]],
        )
        conn.execute(
            f"""
            INSERT INTO {RAW_SCHEMA}.{TABLE} ({column_list})
            SELECT {select_list}
            FROM file_df
            """
        )
        conn.execute(
            f"""
            INSERT OR REPLACE INTO {RAW_SCHEMA}.{CONTROL_TABLE}
            VALUES (?, ?, ?, ?, ?, ?, ?, current_timestamp)
            """,
            [
                DATASET,
                file["file_name"],
                file["s3_key"],
                file["etag"],
                int(file["size"]),
                file["last_modified"],
                len(df),
            ],
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.unregister("file_df")

    logger.info("Loaded %s rows from %s", len(df), file["file_name"])
    return len(df)


def full_refresh(conn: duckdb.DuckDBPyConnection) -> None:
    logger.warning("Full refresh: dropping raw.%s and its control entries", TABLE)
    conn.execute(f"DROP TABLE IF EXISTS {RAW_SCHEMA}.{TABLE}")
    conn.execute(f"DELETE FROM {RAW_SCHEMA}.{CONTROL_TABLE} WHERE dataset = ?", [DATASET])


def run(step: Step, refresh: bool = False, dry_run: bool = False) -> None:
    """Load new and changed files, reporting progress on step (see pipeline/run_log.py)."""

    files = list_files(prefix=ONS_PREFIX, extension=".parquet")

    if files.empty:
        raise RuntimeError(f"No parquet files found under s3 prefix '{ONS_PREFIX}'")

    logger.info("%s source files listed", len(files))

    conn = get_connection()

    try:
        ensure_tables(conn)

        if refresh and not dry_run:
            full_refresh(conn)
            ensure_tables(conn)

        bootstrap_control(conn)

        to_load = files if refresh else plan_loads(conn, files)

        logger.info("%s files to load: %s", len(to_load), list(to_load["file_name"]))

        if dry_run:
            step.skip(f"Dry run: {len(to_load)} file(s) would be loaded")
            return

        step.rows_loaded = 0
        failed = []
        for _, file in to_load.iterrows():
            try:
                step.rows_loaded += load_file(conn, file)
            except Exception:
                logger.exception("Failed to load %s", file["file_name"])
                failed.append(file["file_name"])

        step.message = f"{len(to_load) - len(failed)} of {len(to_load)} file(s) loaded"

        if failed:
            raise RuntimeError(f"{len(failed)} file(s) failed to load: {failed}")

    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Drop raw.generation and reload every source file.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Only list the files that would be loaded.",
    )
    args = parser.parse_args()

    with track_step("extract_generation") as step:
        run(step, refresh=args.full_refresh, dry_run=args.dry_run)
