"""
ons_pipeline: the ons_data pipeline (python -m pipeline) as an Airflow DAG.

    extract_generation >> extract_modalidade >> is_location_day
        >> extract_epe_plants >> extract_siga >> dbt_build >> check_alerts

Every task starts a container from the ons_data image (the repo's Dockerfile)
and runs one pipeline step with `python -m pipeline --only <step>`. All tasks
of a DAG run record under the same pipeline run id (ops.pipeline_runs,
ops.dbt_results), so monitoring.mon_pipeline_runs shows one run per DAG run,
as for a local `python -m pipeline`. A retry records a new attempt under the
same run id; monitoring counts the latest attempt.

- Schedule: daily at 08:00 Brasília time. The plant-location loads (EPE
  WebMap, ANEEL SIGA) change rarely and run on Mondays only, or when the run
  is triggered with the param include_locations=true; on other days they are
  skipped and dbt builds on the locations already loaded.
- One run at a time and tasks in sequence: DuckDB allows one writing process.
- check_alerts runs even when a step failed, and fails the DAG run when an
  alert is critical (python -m pipeline.alerts), so a failed step still
  alerts through logs/alerts.jsonl and email. The email credentials file
  (ALERT_SECRETS_FILE, a host path set in airflow/.env) is mounted read-only
  into the check_alerts container only: Airflow never reads the credentials.
"""

import os

import pendulum
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Param, task
from docker.types import Mount

HOST_DIR = os.environ.get("ONS_DATA_HOST_DIR", "/path/to/ons_data")
IMAGE = os.environ.get("ONS_DATA_IMAGE", "ons_data:latest")
TMP_VOLUME = os.environ.get("ONS_DATA_TMP_VOLUME", "ons_data_duckdb_tmp")
TIMEZONE = "America/Sao_Paulo"
# Host path of the alert email credentials (KEY=value file), optional
ALERT_SECRETS_FILE = os.environ.get("ALERT_SECRETS_FILE", "").strip()
SECRETS_TARGET = "/run/secrets/alert_email.env"
# Grafana monitoring Postgres, as seen from a container (empty: no sync)
MONITORING_DB_HOST = os.environ.get("MONITORING_DB_HOST", "").strip()

# Same mounts as the repo's docker-compose.yml: the DuckDB file, logs and
# Tableau CSVs on the host, and DuckDB's spill directory on a named volume
MOUNTS = [
    Mount(source=f"{HOST_DIR}/data", target="/app/data", type="bind"),
    Mount(source=f"{HOST_DIR}/logs", target="/app/logs", type="bind"),
    Mount(source=f"{HOST_DIR}/dashboards/data", target="/app/dashboards/data", type="bind"),
    Mount(source=TMP_VOLUME, target="/tmp/duckdb", type="volume"),
]

# One pipeline run id per DAG run, in the format of pipeline/run_log.py
# (e.g. 20261209T110000Z-airflow); stable across retries of the same DAG run.
# run_after is in UTC: the scheduled time, or the trigger time of a manual run.
RUN_ID = "{{ dag_run.run_after.strftime('%Y%m%dT%H%M%SZ') }}-airflow"


class PipelineDockerOperator(DockerOperator):
    """DockerOperator without template files. DockerOperator renders any string
    ending in .sh, .bash or .env as the name of a template file, so the secrets
    file mount (a host path ending in .env) would fail with TemplateNotFound.
    Jinja expressions such as RUN_ID still render."""

    template_ext = ()


def pipeline_task(
    task_id: str,
    command: list[str],
    mounts: list[Mount] = MOUNTS,
    environment: dict[str, str] | None = None,
    **kwargs,
) -> DockerOperator:
    return PipelineDockerOperator(
        task_id=task_id,
        image=IMAGE,
        command=command,
        mounts=mounts,
        # run id in every log line
        environment={"PIPELINE_RUN_ID": RUN_ID, **(environment or {})},
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,  # the Airflow container's /tmp is not a host path
        auto_remove="success",
        do_xcom_push=False,
        **kwargs,
    )


def step(name: str, **kwargs) -> DockerOperator:
    return pipeline_task(
        name,
        ["python", "-m", "pipeline", "--only", name, "--run-id", RUN_ID, "--skip-alerts"],
        **kwargs,
    )


with DAG(
    dag_id="ons_pipeline",
    description="ONS generation: ingestion, dbt build and alert check",
    schedule="0 8 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "Tayzer",
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=10),
        "execution_timeout": pendulum.duration(minutes=30),
    },
    params={
        "include_locations": Param(
            False, type="boolean", description="Run the plant-location loads on any day."
        ),
    },
    tags=["ons_data", "dbt", "duckdb"],
    doc_md=__doc__,
) as dag:
    # Downloads from ONS S3: network errors are worth a retry
    extract_generation = step("extract_generation")
    extract_modalidade = step("extract_modalidade")

    # ignore_downstream_trigger_rules=False: skip only the location loads,
    # not dbt_build and check_alerts after them
    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def is_location_day(params=None, dag_run=None) -> bool:
        weekday = pendulum.instance(dag_run.run_after).in_timezone(TIMEZONE).day_of_week
        return bool(params["include_locations"]) or weekday == pendulum.MONDAY

    extract_epe_plants = step("extract_epe_plants")
    extract_siga = step("extract_siga")

    # A failed build is a data or model problem, not a transient one: no retry.
    # none_failed: runs after skipped location loads.
    dbt_build = step(
        "dbt_build",
        retries=0,
        execution_timeout=pendulum.duration(hours=1),
        trigger_rule="none_failed",
    )

    # all_done: also after a failed step, so the failure alerts
    check_alerts = pipeline_task(
        "check_alerts",
        ["python", "-m", "pipeline.alerts", RUN_ID],
        # Without a secrets file, email is off and the alerts go to the log and file
        mounts=MOUNTS
        + (
            [Mount(source=ALERT_SECRETS_FILE, target=SECRETS_TARGET, type="bind", read_only=True)]
            if ALERT_SECRETS_FILE
            else []
        ),
        environment={
            **({"ALERT_SECRETS_FILE": SECRETS_TARGET} if ALERT_SECRETS_FILE else {}),
            # The alert check also copies the monitoring tables to Grafana's Postgres
            **({"MONITORING_DB_HOST": MONITORING_DB_HOST} if MONITORING_DB_HOST else {}),
        },
        extra_hosts={"host.docker.internal": "host-gateway"},
        retries=0,
        trigger_rule="all_done",
    )

    (
        extract_generation
        >> extract_modalidade
        >> is_location_day()
        >> extract_epe_plants
        >> extract_siga
        >> dbt_build
        >> check_alerts
    )
