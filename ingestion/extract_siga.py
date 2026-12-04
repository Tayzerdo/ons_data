"""
Ingestion of ANEEL SIGA (Sistema de Informações de Geração da ANEEL) into
raw.siga_empreendimentos.

SIGA lists every generation enterprise registered at ANEEL, keyed by CEG, with
its coordinates and municipalities. It is used to locate the ONS plants
(dim_production_plants) on a map.

The source is a single CSV that ANEEL overwrites (current state only), so the
raw table is replaced on every load. Values are kept as published (text).

The CSV URL is resolved through the ANEEL open data portal (CKAN API). SIGA is
an optional enrichment: if the download fails, a warning is logged, the previous
load (if any) is kept and the script exits successfully, so a pipeline run is
not blocked by the ANEEL portal. Use --strict to fail instead. If the portal is
unreachable, download the CSV in a browser and load it with --file.

Usage:
    python -m ingestion.extract_siga
    python -m ingestion.extract_siga --file ~/Downloads/siga-empreendimentos-geracao.csv
    python -m ingestion.extract_siga --url https://.../siga-empreendimentos-geracao.csv
"""

import argparse
import csv
import hashlib
import io
import json
import logging
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from ingestion.db import RAW_SCHEMA, get_connection, normalize_columns
from ingestion.http import http_get, run_optional_load
from pipeline.run_log import track_step

logger = logging.getLogger("extract_siga")

TABLE = "siga_empreendimentos"

CKAN_PACKAGE_URL = (
    "https://dadosabertos.aneel.gov.br/api/3/action/package_show"
    "?id=siga-sistema-de-informacoes-de-geracao-da-aneel"
)
CSV_NAME_HINT = "empreendimentos-geracao"

# Columns read by stg_aneel_generation_enterprises (after normalize_columns).
# Keep both lists in sync: a renamed source column must fail here, not in dbt.
REQUIRED_COLUMNS = [
    "codceg",
    "nomempreendimento",
    "sigufprincipal",
    "dscfaseusina",
    "dscmuninicpios",
    "numcoordnempreendimento",
    "numcoordeempreendimento",
]


def resolve_csv_url() -> str:
    """Find the SIGA enterprises CSV among the resources of the CKAN package."""

    package = json.loads(http_get(CKAN_PACKAGE_URL))["result"]

    candidates = [
        resource["url"]
        for resource in package["resources"]
        if (resource.get("format") or "").upper() == "CSV"
        and CSV_NAME_HINT in resource["url"].lower()
    ]

    if len(candidates) != 1:
        raise RuntimeError(
            f"Expected one CSV resource containing '{CSV_NAME_HINT}' in the SIGA "
            f"package, found {len(candidates)}: {candidates}. Pass --url or --file."
        )

    return candidates[0]


def _decode(content: bytes) -> str:
    """ANEEL CSVs are usually Latin-1; accept UTF-8 (with or without BOM) too."""

    try:
        return content.decode("utf-8-sig")
    except UnicodeDecodeError:
        return content.decode("latin-1")


def parse_csv(content: bytes) -> pd.DataFrame:
    text = _decode(content)
    header = text.split("\n", 1)[0]
    delimiter = csv.Sniffer().sniff(header, delimiters=";,\t").delimiter

    df = pd.read_csv(
        io.StringIO(text),
        sep=delimiter,
        dtype=str,
        keep_default_na=False,
    )
    df = normalize_columns(df)

    missing = [column for column in REQUIRED_COLUMNS if column not in df.columns]
    if missing:
        raise RuntimeError(
            f"SIGA CSV is missing expected columns {missing}. Columns found: {list(df.columns)}"
        )

    return df


def extract_siga(file: Path | None = None, url: str | None = None) -> pd.DataFrame:
    if file is not None:
        source = str(file.expanduser().resolve())
        logger.info("Reading %s", source)
        content = file.expanduser().read_bytes()
    else:
        source = url or resolve_csv_url()
        logger.info("Downloading %s", source)
        content = http_get(source)

    df = parse_csv(content)

    df["source_file"] = source.rsplit("/", 1)[-1]
    df["source_location"] = source
    df["source_sha256"] = hashlib.sha256(content).hexdigest()
    df["source_loaded_at"] = datetime.now(UTC)

    return df


def load_siga(df: pd.DataFrame) -> int:

    conn = get_connection()

    try:
        conn.register("siga_df", df)
        conn.execute(
            f"""
            CREATE OR REPLACE TABLE {RAW_SCHEMA}.{TABLE} AS
            SELECT *
            FROM siga_df
            """
        )
    finally:
        conn.close()

    logger.info("Loaded %s rows into raw.%s", len(df), TABLE)
    return len(df)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--file", type=Path, help="Local SIGA CSV to load.")
    source.add_argument("--url", help="SIGA CSV URL (skips the CKAN lookup).")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Fail when the download fails instead of skipping the load.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    # A missing --file is a usage error, not an unavailable service: always fail.
    with track_step("extract_siga") as step:
        run_optional_load(
            logger,
            TABLE,
            lambda: extract_siga(file=args.file, url=args.url),
            load_siga,
            strict=args.strict or args.file is not None,
            step=step,
        )
