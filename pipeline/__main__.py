"""
Run the whole pipeline in order under one run id: ingestion, then dbt build.

    python -m pipeline                         # every step
    python -m pipeline --skip-locations        # without the optional EPE / SIGA loads
    python -m pipeline --from-step dbt_build   # resume from a step after a failure
    python -m pipeline --only extract_modalidade
    python -m pipeline --only dbt_build --run-id <id> --skip-alerts   # one Airflow task

The run stops at the first failed step. Every step is recorded in
ops.pipeline_runs and every dbt node in ops.dbt_results (see
pipeline/run_log.py); monitoring.mon_pipeline_runs summarizes each run and
names the step or dbt node where it broke. Logs: logs/pipeline.log (ingestion)
and logs/dbt.log.

At the end of every run the alert rules (monitoring.mon_alerts) are checked
and any alert is sent to logs/pipeline.log and logs/alerts.jsonl (see
pipeline/alerts.py). The Airflow DAG (airflow/dags/ons_pipeline.py) runs
each step as its own task with a shared --run-id and --skip-alerts, then checks
the alerts once in a last task (python -m pipeline.alerts <run id>).
"""

import argparse
import json
import logging
import os
import subprocess
import sys
from contextlib import suppress
from dataclasses import dataclass

from ingestion.db import PROJECT_ROOT, get_connection
from pipeline.alerts import check_run
from pipeline.run_log import OPS_SCHEMA, RUN_ID_ENV, TABLE, new_run_id, track_step

logger = logging.getLogger("pipeline")


@dataclass(frozen=True)
class PipelineStep:
    name: str
    command: list[str]
    location: bool = False  # optional plant-location enrichment


STEPS = [
    PipelineStep("extract_generation", [sys.executable, "-m", "ingestion.extract_generation"]),
    PipelineStep("extract_modalidade", [sys.executable, "-m", "ingestion.extract_modalidade"]),
    PipelineStep(
        "extract_epe_plants", [sys.executable, "-m", "ingestion.extract_epe_plants"], True
    ),
    PipelineStep("extract_siga", [sys.executable, "-m", "ingestion.extract_siga"], True),
    PipelineStep("dbt_build", ["dbt", "build"]),
]
STEP_NAMES = [step.name for step in STEPS]


def step_recorded(run_id: str, step_name: str) -> bool:
    conn = get_connection()
    try:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {OPS_SCHEMA}")
        exists = conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = ? AND table_name = ?",
            [OPS_SCHEMA, TABLE],
        ).fetchone()[0]
        if not exists:
            return False
        return (
            conn.execute(
                f"SELECT count(*) FROM {OPS_SCHEMA}.{TABLE} WHERE run_id = ? AND step = ?",
                [run_id, step_name],
            ).fetchone()[0]
            > 0
        )
    finally:
        conn.close()


def run_ingestion(step: PipelineStep, run_id: str) -> None:
    # Ingestion scripts record their own step in ops.pipeline_runs (track_step),
    # so they log the same way when run on their own.
    completed = subprocess.run(step.command, cwd=PROJECT_ROOT, env=os.environ)
    if completed.returncode != 0:
        error = RuntimeError(f"{step.name} failed with exit code {completed.returncode}")
        # The script died before it could record itself (e.g. an import error).
        if not step_recorded(run_id, step.name):
            with suppress(RuntimeError), track_step(step.name):
                raise error
        raise error


def summarize_dbt_results() -> tuple[str, list[str]]:
    """Status counts and failed nodes from dbt's target/run_results.json."""

    results = json.loads((PROJECT_ROOT / "target" / "run_results.json").read_text())["results"]
    counts: dict[str, int] = {}
    for result in results:
        counts[result["status"]] = counts.get(result["status"], 0) + 1
    # unique_id is <resource_type>.<project>.<name>[.<hash>]: keep the name
    failed = [r["unique_id"].split(".")[2] for r in results if r["status"] in ("error", "fail")]
    summary = " ".join(f"{status.upper()}={n}" for status, n in sorted(counts.items()))
    return summary, failed


def run_dbt(step: PipelineStep) -> None:
    with track_step(step.name) as tracked:
        completed = subprocess.run(step.command, cwd=PROJECT_ROOT, env=os.environ)
        try:
            tracked.message, failed = summarize_dbt_results()
        except (OSError, ValueError, KeyError):
            failed = []
        if completed.returncode != 0:
            raise RuntimeError(
                f"dbt build failed (exit code {completed.returncode}); "
                f"failed nodes: {failed or 'see logs/dbt.log'}"
            )


def print_summary(run_id: str) -> None:
    conn = get_connection()
    try:
        rows = conn.execute(
            f"""
            SELECT step, status, round(duration_seconds, 1), rows_loaded, message
            FROM {OPS_SCHEMA}.{TABLE}
            WHERE run_id = ?
            ORDER BY started_at
            """,
            [run_id],
        ).fetchall()
    finally:
        conn.close()

    print(f"\nRun {run_id}")
    for step, status, seconds, rows_loaded, message in rows:
        rows_text = f"{rows_loaded:,} rows" if rows_loaded is not None else ""
        print(f"  {step:<20} {status:<12} {seconds or 0:>8}s  {rows_text:<16} {message or ''}")


def print_alerts(alerts: list[dict[str, str]]) -> None:
    if not alerts:
        print("  no alerts")
        return
    print(f"\n{len(alerts)} alert(s), also in logs/alerts.jsonl:")
    for alert in alerts:
        print(f"  {alert['severity'].upper():<9} {alert['rule']:<24} {alert['message']}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--skip-locations",
        action="store_true",
        help="Skip the optional plant-location loads (EPE WebMap, ANEEL SIGA).",
    )
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--from-step", choices=STEP_NAMES, help="Start at this step.")
    selection.add_argument("--only", choices=STEP_NAMES, help="Run only this step.")
    parser.add_argument(
        "--run-id",
        help="Record the steps under this run id instead of a new one (e.g. one Airflow DAG run).",
    )
    parser.add_argument(
        "--skip-alerts",
        action="store_true",
        help="Do not check the alert rules at the end (the caller checks them once per run).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    steps = STEPS
    if args.from_step:
        steps = steps[STEP_NAMES.index(args.from_step) :]
    if args.only:
        steps = [step for step in steps if step.name == args.only]
    if args.skip_locations:
        steps = [step for step in steps if not step.location]

    run_id = args.run_id or new_run_id()
    os.environ[RUN_ID_ENV] = run_id
    logger.info("Run %s: steps %s", run_id, [step.name for step in steps])

    exit_code = 0
    try:
        for step in steps:
            if step.name == "dbt_build":
                run_dbt(step)
            else:
                run_ingestion(step, run_id)
    except RuntimeError as error:
        logger.error("Run %s stopped: %s", run_id, error)
        exit_code = 1
    except KeyboardInterrupt:
        logger.error("Run %s interrupted", run_id)
        exit_code = 130

    alerts = [] if args.skip_alerts else check_run(run_id)
    print_summary(run_id)
    if not args.skip_alerts:
        print_alerts(alerts)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
