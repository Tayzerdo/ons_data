"""
Check that the Airflow DAG (airflow/dags/ons_pipeline.py) loads and keeps the
pipeline order. Runs inside the apache/airflow image (see .github/workflows/ci.yml):

    docker run --rm -v "$PWD/airflow/dags:/opt/airflow/dags:ro" -v "$PWD/ci:/ci:ro" \
        -e AIRFLOW__CORE__LOAD_EXAMPLES=false apache/airflow:3.4.0 python /ci/check_airflow_dag.py
"""

import sys

from airflow.dag_processing.dagbag import DagBag

EXPECTED_ORDER = [
    "extract_generation",
    "extract_modalidade",
    "is_location_day",
    "extract_epe_plants",
    "extract_siga",
    "dbt_build",
    "check_alerts",
]


def main() -> int:
    dagbag = DagBag("/opt/airflow/dags")
    if dagbag.import_errors:
        for path, error in dagbag.import_errors.items():
            print(f"Import error in {path}:\n{error}")
        return 1

    dag = dagbag.dags["ons_pipeline"]
    order = [task.task_id for task in dag.topological_sort()]
    if order != EXPECTED_ORDER:
        print(f"Unexpected task order: {order}")
        return 1
    for task_id, downstream in zip(order, order[1:], strict=False):
        if dag.get_task(task_id).downstream_task_ids != {downstream}:
            print(f"{task_id} should lead only to {downstream}")
            return 1
    if dag.max_active_runs != 1 or dag.max_active_tasks != 1:
        print("DuckDB allows one writer: the DAG must run one run and one task at a time")
        return 1

    print(f"ons_pipeline OK: {' >> '.join(order)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
