"""Check that semantic layer metrics match the marts and reports.

Runs MetricFlow queries by day and compares each value with the same number
computed directly from the dbt models, so metric definitions (semantic layer)
and table definitions (marts, reports) cannot drift apart unnoticed.

Run after `dbt build`, with the same environment as dbt:
    DBT_PROFILES_DIR=ci ONS_DB_PATH=data/ci.duckdb python ci/check_metrics.py
"""

import csv
import math
import os
import shutil
import subprocess
import sys
import tempfile

import duckdb

METRICS = [
    "total_generation_mwh",
    "generation_records",
    "missing_value_records",
    "reporting_entities",
    "capacity_factor",
]

EXPECTED_SQL = """
with daily as (
    select
        dte_date,
        sum(val_generation_mwh) as total_generation_mwh,
        sum(num_hours_reported) as generation_records,
        sum(num_hours_missing) as missing_value_records,
        count(distinct cod_generation_entity_key) as reporting_entities
    from marts.fct_power_generation_daily
    group by dte_date
),

capacity as (
    -- Same definition as val_capacity_factor in rpt_generation_daily,
    -- aggregated over plants: generation / (authorized power x hours with a value)
    select
        dte_date,
        sum(val_generation_mwh) filter (where val_authorized_power_mw > 0)
            / nullif(sum(val_authorized_power_mw * num_hours_with_value)
                filter (where val_authorized_power_mw > 0), 0) as capacity_factor
    from reporting.rpt_generation_daily
    group by dte_date
)

select daily.*, capacity.capacity_factor
from daily
left join capacity on daily.dte_date = capacity.dte_date
"""


def query_metrics(path: str) -> dict[str, dict[str, float | None]]:
    mf = shutil.which("mf")
    if mf is None:
        sys.exit("mf (dbt-metricflow) is not installed: pip install -r requirements-dev.txt")
    subprocess.run(
        [
            mf,
            "query",
            "--metrics",
            ",".join(METRICS),
            "--group-by",
            "metric_time__day",
            "--csv",
            path,
        ],
        check=True,
        capture_output=True,
    )
    with open(path, newline="") as f:
        return {
            row["metric_time__day"][:10]: {m: float(row[m]) if row[m] else None for m in METRICS}
            for row in csv.DictReader(f)
        }


def query_expected(db_path: str) -> dict[str, dict[str, float | None]]:
    with duckdb.connect(db_path, read_only=True) as con:
        cursor = con.execute(EXPECTED_SQL)
        columns = [c[0] for c in cursor.description]
        return {
            str(row[0]): {
                m: (None if row[columns.index(m)] is None else float(row[columns.index(m)]))
                for m in METRICS
            }
            for row in cursor.fetchall()
        }


def same(a: float | None, b: float | None) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-6)


def main() -> int:
    db_path = os.environ.get("ONS_DB_PATH", "data/ci.duckdb")
    with tempfile.TemporaryDirectory() as tmp:
        actual = query_metrics(os.path.join(tmp, "metrics.csv"))
    expected = query_expected(db_path)

    problems = []
    for day in sorted(set(actual) | set(expected)):
        if day not in actual or day not in expected:
            problems.append(f"{day}: only in {'metrics' if day in actual else 'marts'}")
            continue
        for metric in METRICS:
            if not same(actual[day][metric], expected[day][metric]):
                problems.append(
                    f"{day} {metric}: metric={actual[day][metric]} marts={expected[day][metric]}"
                )

    if problems:
        print(f"{len(problems)} metric value(s) differ from the marts:")
        print("\n".join(problems[:50]))
        return 1
    print(f"OK: {len(METRICS)} metrics match the marts on {len(expected)} days.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
