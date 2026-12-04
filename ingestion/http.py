"""HTTP helpers for optional enrichment sources (ANEEL, EPE)."""

import json
import logging
import urllib.error
import urllib.request
from collections.abc import Callable

from pipeline.run_log import Step

TIMEOUT_SECONDS = 120

# Errors that mean "the remote service is unavailable", as opposed to bugs or
# unexpected content, which must still fail.
NETWORK_ERRORS = (urllib.error.URLError, TimeoutError, ConnectionError)


def http_get(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "ons-data-pipeline"})
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        return response.read()


def http_get_json(url: str) -> dict:
    return json.loads(http_get(url))


def run_optional_load(
    logger: logging.Logger,
    table: str,
    extract: Callable[[], object],
    load: Callable[[object], int],
    strict: bool,
    step: Step,
) -> None:
    """
    Extract and load an optional source, reporting the rows loaded on step.
    When the remote service is unreachable, log a warning and mark the step
    as skipped, keeping the previous content of raw.<table>, unless strict
    is set.
    """

    try:
        data = extract()
    except NETWORK_ERRORS as error:
        if strict:
            raise
        logger.warning(
            "Download failed (%s). Skipping the load: raw.%s keeps its previous "
            "content, if any. Retry later or use --strict to fail.",
            error,
            table,
        )
        step.skip(f"Source unreachable, previous load kept: {error}")
        return

    step.rows_loaded = load(data)
