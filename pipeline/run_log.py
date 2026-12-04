"""
Run log of the pipeline: one row per step execution in ops.pipeline_runs.

Every step (each ingestion script and the dbt build) is wrapped in track_step,
which records a 'running' row when the step starts and updates it to 'success',
'skipped', 'failed' or 'interrupted' when it ends, with duration, rows loaded
and the error message. Steps of the same pipeline run share a run_id, passed
to child processes through the PIPELINE_RUN_ID environment variable (dbt
stores it too, in ops.dbt_results). A script run on its own gets a new run_id.

Rows still 'running' after the process is gone mean the process was killed
(e.g. out of memory) before it could record the outcome.
"""

import logging
import os
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime

from ingestion.db import get_connection

logger = logging.getLogger("run_log")

OPS_SCHEMA = "ops"
TABLE = "pipeline_runs"
RUN_ID_ENV = "PIPELINE_RUN_ID"
MAX_MESSAGE_LENGTH = 2000

DDL = f"""
CREATE TABLE IF NOT EXISTS {OPS_SCHEMA}.{TABLE} (
    run_id VARCHAR NOT NULL,
    step_id VARCHAR NOT NULL,
    step VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    duration_seconds DOUBLE,
    rows_loaded BIGINT,
    message VARCHAR
)
"""


def new_run_id() -> str:
    """Readable, sortable run id, e.g. 20261204T091500Z-3f9a1c."""

    return f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"


def current_run_id() -> str:
    """The run id of this process, inherited from PIPELINE_RUN_ID or created once."""

    if not os.environ.get(RUN_ID_ENV):
        os.environ[RUN_ID_ENV] = new_run_id()
    return os.environ[RUN_ID_ENV]


def _execute(sql: str, params: list) -> None:
    # A short-lived connection per write: DuckDB allows one writing process,
    # so the log must not hold the database while a step (e.g. dbt) runs.
    conn = get_connection()
    try:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {OPS_SCHEMA}")
        conn.execute(DDL)
        conn.execute(sql, params)
    finally:
        conn.close()


@dataclass
class Step:
    """Handle given to the wrapped code to report what the step did."""

    name: str
    status: str = "success"
    rows_loaded: int | None = None
    message: str | None = None

    def skip(self, message: str) -> None:
        self.status = "skipped"
        self.message = message


@contextmanager
def track_step(name: str) -> Iterator[Step]:
    """Record the execution of a pipeline step in ops.pipeline_runs."""

    run_id = current_run_id()
    step_id = uuid.uuid4().hex
    step = Step(name)

    _execute(
        f"INSERT INTO {OPS_SCHEMA}.{TABLE} (run_id, step_id, step, status, started_at) "
        "VALUES (?, ?, ?, 'running', ?)",
        [run_id, step_id, name, datetime.now(UTC)],
    )
    logger.info("Run %s: step %s started", run_id, name)
    start = time.monotonic()

    try:
        yield step
    except BaseException as error:
        step.status = "interrupted" if isinstance(error, KeyboardInterrupt) else "failed"
        step.message = f"{type(error).__name__}: {error}"
        raise
    finally:
        duration = round(time.monotonic() - start, 3)
        message = step.message[:MAX_MESSAGE_LENGTH] if step.message else None
        try:
            _execute(
                f"UPDATE {OPS_SCHEMA}.{TABLE} "
                "SET status = ?, finished_at = ?, duration_seconds = ?, "
                "rows_loaded = ?, message = ? "
                "WHERE step_id = ?",
                [step.status, datetime.now(UTC), duration, step.rows_loaded, message, step_id],
            )
        except Exception:
            # Never hide the step's own error behind a logging error.
            logger.exception("Could not record the end of step %s", name)
        logger.info("Run %s: step %s %s in %.1fs", run_id, name, step.status, duration)
