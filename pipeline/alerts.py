"""
Alerts of a pipeline run: read monitoring.mon_alerts and notify.

The alert rules live in dbt (models/monitoring/mon_alerts.sql), so they are
documented and tested like any other model. This module runs at the end of
every `python -m pipeline` run, reads the alerts of that run and sends each one
to every notifier: the pipeline log (logs/pipeline.log) and a JSON Lines file
(logs/alerts.jsonl), one alert per line, for other tools to read.

A new channel (Slack, email) is one more function in NOTIFIERS.

If the alerts cannot be read (e.g. mon_alerts was never built), an
alert_check_failed alert is sent instead, so a broken alert check is not silent.

    python -m pipeline.alerts            # alerts of the latest run
    python -m pipeline.alerts <run_id>   # alerts of a given run
"""

import json
import logging
import sys
from collections.abc import Callable
from datetime import UTC, datetime

from ingestion.db import PROJECT_ROOT, get_connection

logger = logging.getLogger("alerts")

ALERTS_FILE = PROJECT_ROOT / "logs" / "alerts.jsonl"

ALERTS_SQL = """
SELECT cod_run_id, dsc_alert_rule, dsc_severity, dsc_alert_subject, dsc_alert_message
FROM monitoring.mon_alerts
WHERE cod_run_id = ?
"""

LATEST_RUN_SQL = """
SELECT cod_run_id FROM monitoring.mon_pipeline_runs ORDER BY dtm_run_started DESC LIMIT 1
"""

Alert = dict[str, str]


def read_alerts(run_id: str) -> list[Alert]:
    conn = get_connection()
    try:
        cursor = conn.execute(ALERTS_SQL, [run_id])
        columns = [c[0] for c in cursor.description]
        rows = cursor.fetchall()
    finally:
        conn.close()
    return [
        {
            "run_id": row[columns.index("cod_run_id")],
            "rule": row[columns.index("dsc_alert_rule")],
            "severity": row[columns.index("dsc_severity")],
            "subject": row[columns.index("dsc_alert_subject")],
            "message": row[columns.index("dsc_alert_message")],
        }
        for row in rows
    ]


def notify_log(alert: Alert) -> None:
    level = logging.ERROR if alert["severity"] == "critical" else logging.WARNING
    logger.log(level, "ALERT %s [%s] %s", alert["rule"], alert["subject"], alert["message"])


def notify_file(alert: Alert) -> None:
    ALERTS_FILE.parent.mkdir(parents=True, exist_ok=True)
    with ALERTS_FILE.open("a", encoding="utf-8") as f:
        f.write(json.dumps({"alerted_at": datetime.now(UTC).isoformat(), **alert}) + "\n")


NOTIFIERS: list[Callable[[Alert], None]] = [notify_log, notify_file]


def send(alert: Alert) -> None:
    for notifier in NOTIFIERS:
        try:
            notifier(alert)
        except Exception:
            # One broken channel must not stop the others.
            logger.exception("Notifier %s failed", notifier.__name__)


def check_run(run_id: str) -> list[Alert]:
    """Send the alerts of a run to every notifier and return them."""

    try:
        alerts = read_alerts(run_id)
    except Exception as error:
        alerts = [
            {
                "run_id": run_id,
                "rule": "alert_check_failed",
                "severity": "critical",
                "subject": "monitoring.mon_alerts",
                "message": f"Could not read alerts: {type(error).__name__}: {error}",
            }
        ]
    for alert in alerts:
        send(alert)
    if not alerts:
        logger.info("Run %s: no alerts", run_id)
    return alerts


def main() -> int:
    if len(sys.argv) > 1:
        run_id = sys.argv[1]
    else:
        conn = get_connection()
        try:
            row = conn.execute(LATEST_RUN_SQL).fetchone()
        finally:
            conn.close()
        if row is None:
            print("No pipeline runs recorded.")
            return 0
        run_id = row[0]
    alerts = check_run(run_id)
    return 1 if any(alert["severity"] == "critical" for alert in alerts) else 0


if __name__ == "__main__":
    sys.exit(main())
