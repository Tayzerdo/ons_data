"""
Ingestion of power plant locations from the EPE WebMap (ArcGIS REST service of
Empresa de Pesquisa Energética) into raw.epe_power_plants.

The WebMap publishes one point layer per source and status (existing / planned
wind, photovoltaic, hydro, small hydro, micro hydro, biomass, fossil and nuclear
thermal plants), each with the ANEEL CEG. Layers are discovered by name, so a
change in layer ids does not break the load. Coordinates are requested in
WGS84 (EPSG:4326). Other attributes are kept as JSON in attributes_json.

Like SIGA, this is an optional enrichment: if the service is unreachable the
load is skipped (previous content kept) unless --strict is given. The raw table
is replaced on every load.

Usage:
    python -m ingestion.extract_epe_plants
"""

import argparse
import json
import logging
import urllib.parse
from datetime import UTC, datetime

import pandas as pd

from ingestion.db import RAW_SCHEMA, get_connection
from ingestion.http import http_get_json, run_optional_load
from pipeline.run_log import track_step

logger = logging.getLogger("extract_epe_plants")

TABLE = "epe_power_plants"

SERVICE_URL = "https://gisepeprd2.epe.gov.br/arcgis/rest/services/WMS_Webmap_EPE_Data/MapServer"
# Point layers named "<Source> - Existing Power Plants" / "- Planned Power Plants".
LAYER_SUFFIXES = {
    "existing power plants": "Existing",
    "planned power plants": "Planned",
}
PAGE_SIZE = 1000


def _query_url(layer_id: int, **params: object) -> str:
    return f"{SERVICE_URL}/{layer_id}/query?" + urllib.parse.urlencode(params)


def discover_layers() -> list[dict]:
    layers = http_get_json(f"{SERVICE_URL}/layers?f=json")["layers"]
    selected = []

    for layer in layers:
        name = layer["name"].strip()
        status = next(
            (value for suffix, value in LAYER_SUFFIXES.items() if name.lower().endswith(suffix)),
            None,
        )
        if status is None or layer.get("geometryType") != "esriGeometryPoint":
            continue
        if not any(field["name"].lower() == "ceg" for field in layer.get("fields") or []):
            raise RuntimeError(f"EPE layer '{name}' ({layer['id']}) has no CEG field")
        selected.append({"id": layer["id"], "name": name, "status": status})

    if not selected:
        raise RuntimeError(f"No power plant layers found in {SERVICE_URL}")

    return selected


def fetch_layer(layer: dict) -> list[dict]:
    expected = http_get_json(
        _query_url(layer["id"], where="1=1", returnCountOnly="true", f="json")
    )["count"]

    records = []
    while len(records) < expected:
        page = http_get_json(
            _query_url(
                layer["id"],
                where="1=1",
                outFields="*",
                returnGeometry="true",
                outSR=4326,
                orderByFields="OBJECTID",
                resultOffset=len(records),
                resultRecordCount=PAGE_SIZE,
                f="json",
            )
        )
        if "error" in page:
            raise RuntimeError(f"EPE layer {layer['id']} query failed: {page['error']}")

        features = page.get("features", [])
        if not features:
            break

        for feature in features:
            attributes = {key.lower(): value for key, value in feature["attributes"].items()}
            geometry = feature.get("geometry") or {}
            records.append(
                {
                    "layer_id": layer["id"],
                    "layer_name": layer["name"],
                    "dsc_status": layer["status"],
                    "objectid": attributes.get("objectid"),
                    "ceg": attributes.get("ceg"),
                    "nome": attributes.get("nome"),
                    "longitude": geometry.get("x"),
                    "latitude": geometry.get("y"),
                    "attributes_json": json.dumps(attributes, ensure_ascii=False, default=str),
                }
            )

    if len(records) != expected:
        raise RuntimeError(
            f"EPE layer {layer['id']} returned {len(records)} features, expected {expected}"
        )

    logger.info("Layer %s (%s): %s plants", layer["id"], layer["name"], len(records))
    return records


def extract_epe_plants() -> pd.DataFrame:
    records = [record for layer in discover_layers() for record in fetch_layer(layer)]

    df = pd.DataFrame(records)
    df["source_url"] = SERVICE_URL
    df["source_loaded_at"] = datetime.now(UTC)
    return df


def load_epe_plants(df: pd.DataFrame) -> int:

    conn = get_connection()

    try:
        conn.register("epe_df", df)
        conn.execute(
            f"""
            CREATE OR REPLACE TABLE {RAW_SCHEMA}.{TABLE} AS
            SELECT *
            FROM epe_df
            """
        )
    finally:
        conn.close()

    logger.info("Loaded %s rows into raw.%s", len(df), TABLE)
    return len(df)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Fail when the service is unreachable instead of skipping the load.",
    )
    args = parser.parse_args()

    with track_step("extract_epe_plants") as step:
        run_optional_load(logger, TABLE, extract_epe_plants, load_epe_plants, args.strict, step)
