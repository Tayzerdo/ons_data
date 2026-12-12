"""
Alerts of a pipeline run: read monitoring.mon_alerts and notify.

The alert rules live in dbt (models/monitoring/mon_alerts.sql), so they are
documented and tested like any other model. This module runs at the end of
every `python -m pipeline` run (and in the check_alerts task of the Airflow
DAG), reads the alerts of that run and sends them to every notifier:

- the pipeline log (logs/pipeline.log);
- a JSON Lines file (logs/alerts.jsonl), one alert per line, for other tools;
- email: one message per run with all its alerts, critical first, when SMTP is
  configured (EMAIL_TO and SMTP_PASSWORD, see .env.example). Without them email
  is skipped, e.g. in CI.

Then the monitoring tables are copied to Postgres for the Grafana dashboard
(pipeline/monitoring_sync.py), when configured.

A new channel is one more function in NOTIFIERS; it receives all the alerts of
a run. A failing channel is logged and does not stop the others.

Email settings are read from the environment, then from the secrets file named
by ALERT_SECRETS_FILE (a KEY=value file, e.g. kept outside the repo; only the
email keys are read from it). ALERT_SECRETS_FILE itself can be set in the
git-ignored .env at the project root.

If the alerts cannot be read (e.g. mon_alerts was never built), an
alert_check_failed alert is sent instead, so a broken alert check is not silent.

    python -m pipeline.alerts            # alerts of the latest run
    python -m pipeline.alerts <run_id>   # alerts of a given run
    python -m pipeline.alerts --test-email   # check the SMTP settings
"""

import json
import logging
import os
import smtplib
import socket
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from email.message import EmailMessage

from dotenv import dotenv_values, load_dotenv

from ingestion.db import PROJECT_ROOT, get_connection
from pipeline.monitoring_sync import sync_safely

load_dotenv(PROJECT_ROOT / ".env")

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

EMAIL_KEYS = ("EMAIL_TO", "EMAIL_FROM", "SMTP_USER", "SMTP_PASSWORD", "SMTP_HOST", "SMTP_PORT")

Alert = dict[str, str]

SEVERITY_ORDER = {"critical": 0, "warning": 1}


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


def notify_log(alerts: list[Alert]) -> None:
    for alert in alerts:
        level = logging.ERROR if alert["severity"] == "critical" else logging.WARNING
        logger.log(level, "ALERT %s [%s] %s", alert["rule"], alert["subject"], alert["message"])


def notify_file(alerts: list[Alert]) -> None:
    ALERTS_FILE.parent.mkdir(parents=True, exist_ok=True)
    alerted_at = datetime.now(UTC).isoformat()
    with ALERTS_FILE.open("a", encoding="utf-8") as f:
        for alert in alerts:
            f.write(json.dumps({"alerted_at": alerted_at, **alert}) + "\n")


def read_email_config() -> dict[str, str]:
    """The email keys from ALERT_SECRETS_FILE, overridden by the environment."""

    config: dict[str, str] = {}
    secrets_file = os.environ.get("ALERT_SECRETS_FILE", "").strip()
    if secrets_file:
        values = dotenv_values(secrets_file)
        if not values:
            logger.warning("ALERT_SECRETS_FILE %s is missing or empty", secrets_file)
        config.update({key: values[key] for key in EMAIL_KEYS if values.get(key)})
    config.update({key: os.environ[key] for key in EMAIL_KEYS if os.environ.get(key)})
    return {key: value.strip() for key, value in config.items()}


def email_settings() -> dict[str, str] | None:
    """SMTP settings, or None when email is not configured."""

    config = read_email_config()
    to, password = config.get("EMAIL_TO", ""), config.get("SMTP_PASSWORD", "")
    if not to or not password:
        return None
    user = config.get("SMTP_USER") or to.split(",")[0].strip()
    return {
        "to": to,
        "from": config.get("EMAIL_FROM") or user,
        "host": config.get("SMTP_HOST") or "smtp.gmail.com",
        "port": config.get("SMTP_PORT") or "587",
        "user": user,
        "password": password,
    }


def email_subject(alerts: list[Alert]) -> str:
    critical = sum(alert["severity"] == "critical" for alert in alerts)
    run_id = alerts[0]["run_id"]
    if len(alerts) == 1:
        alert = alerts[0]
        return f"[ons_data] {alert['severity'].upper()} {alert['rule']}: run {run_id}"
    level = f"{critical} critical" if critical else "warnings"
    return f"[ons_data] {len(alerts)} alerts ({level}): run {run_id}"


def email_body(alerts: list[Alert]) -> str:
    lines = [f"Pipeline run {alerts[0]['run_id']} raised {len(alerts)} alert(s):", ""]
    for alert in alerts:
        lines += [
            f"{alert['severity'].upper()}  {alert['rule']}  [{alert['subject']}]",
            f"    {alert['message']}",
            "",
        ]
    lines += [
        f"Sent from {socket.gethostname()} at {datetime.now(UTC):%Y-%m-%d %H:%M} UTC.",
        "Details: monitoring.mon_pipeline_runs, monitoring.mon_pipeline_issues, "
        "logs/pipeline.log and logs/alerts.jsonl.",
    ]
    return "\n".join(lines)


def send_email(settings: dict[str, str], subject: str, body: str) -> None:
    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = settings["from"]
    message["To"] = settings["to"]
    message.set_content(body)
    port = int(settings["port"])
    if port == 465:
        smtp = smtplib.SMTP_SSL(settings["host"], port, timeout=30)
    else:
        smtp = smtplib.SMTP(settings["host"], port, timeout=30)
    with smtp:
        if port != 465:
            smtp.starttls()
        smtp.login(settings["user"], settings["password"])
        smtp.send_message(message)


def notify_email(alerts: list[Alert]) -> None:
    settings = email_settings()
    if settings is None:
        logger.debug("Email alerts not configured (EMAIL_TO, SMTP_PASSWORD)")
        return
    send_email(settings, email_subject(alerts), email_body(alerts))
    logger.info("Alert email sent to %s", settings["to"])


NOTIFIERS: list[Callable[[list[Alert]], None]] = [notify_log, notify_file, notify_email]


def send(alerts: list[Alert]) -> None:
    for notifier in NOTIFIERS:
        try:
            notifier(alerts)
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
    alerts.sort(key=lambda alert: SEVERITY_ORDER.get(alert["severity"], len(SEVERITY_ORDER)))
    if alerts:
        send(alerts)
    else:
        logger.info("Run %s: no alerts", run_id)
    # Copy the run log and alerts to the Grafana stack, when configured
    sync_safely()
    return alerts


def test_email() -> int:
    settings = email_settings()
    if settings is None:
        print("Email not configured: set EMAIL_TO and SMTP_PASSWORD (see .env.example).")
        return 1
    send_email(
        settings,
        "[ons_data] Test alert email",
        f"Alert email works: sent from {socket.gethostname()} through "
        f"{settings['host']}:{settings['port']} as {settings['user']}.",
    )
    print(f"Test email sent to {settings['to']}.")
    return 0


def main() -> int:
    if sys.argv[1:] == ["--test-email"]:
        return test_email()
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
