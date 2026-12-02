"""
Ingestion of ONS "Modalidade de Operação da Usina" into raw.modalidade_usina.

The source is a single file that ONS overwrites (current state only), so the raw
table is replaced on every load. History is preserved downstream by the dbt
snapshot `snp_modalidade_usina` — run `dbt snapshot` after each ingestion.

Usage:
    python -m ingestion.extract_modalidade
"""

import logging
from datetime import datetime, timezone

import pandas as pd

from ingestion.db import RAW_SCHEMA, get_connection, normalize_columns
from ingestion.ons_s3 import list_files


logger = logging.getLogger("extract_modalidade")

DATASET = "modalidade_usina"
ONS_PREFIX = f"dataset/{DATASET}"
TABLE = "modalidade_usina"


def extract_modalidade() -> pd.DataFrame:
    """Download the modalidade_usina file with standardized column names and lineage."""

    files = list_files(prefix=ONS_PREFIX, extension=".parquet")

    if len(files) != 1:
        raise RuntimeError(
            f"Expected exactly one parquet file under '{ONS_PREFIX}', "
            f"found {len(files)}: {list(files['file_name'])}"
        )

    file = files.iloc[0]

    logger.info("Downloading %s", file["file_name"])

    df = normalize_columns(pd.read_parquet(file["url"]))

    df["source_file"] = file["file_name"]
    df["source_etag"] = file["etag"]
    df["source_last_modified"] = file["last_modified"]
    df["source_loaded_at"] = datetime.now(timezone.utc)

    return df


def load_modalidade(df: pd.DataFrame) -> None:

    conn = get_connection()

    try:
        conn.register("modalidade_df", df)
        conn.execute(
            f"""
            CREATE OR REPLACE TABLE {RAW_SCHEMA}.{TABLE} AS
            SELECT *
            FROM modalidade_df
            """
        )
    finally:
        conn.close()

    logger.info("Loaded %s rows into raw.%s", len(df), TABLE)


if __name__ == "__main__":

    load_modalidade(extract_modalidade())

    logger.info("extract_modalidade finished successfully")
