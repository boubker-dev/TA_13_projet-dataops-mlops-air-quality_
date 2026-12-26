"""
Callbacks d'alertes Apache Airflow (Slack #alertes-airflow et Email) - Projet TA13 (KAN-21).
"""

from __future__ import annotations

import json
import logging
import os
import smtplib
import urllib.request
from datetime import datetime, timezone
from email.message import EmailMessage
from typing import Any

import psycopg2

logger = logging.getLogger(__name__)


def _record_alert_log(
    dag_id: str,
    task_id: str,
    run_id: str,
    channel: str,
    status: str,
    details: str,
) -> None:
    """Journalise chaque alerte declenchee dans PostgreSQL pour audit et preuve de test (KAN-21)."""
    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            dbname=os.getenv("POSTGRES_DB", "air_quality"),
            user=os.getenv("POSTGRES_USER", "air_quality_user"),
            password=os.getenv("POSTGRES_PASSWORD", ""),
        )
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS airflow_alert_logs (
                        id SERIAL PRIMARY KEY,
                        dag_id TEXT NOT NULL,
                        task_id TEXT NOT NULL,
                        run_id TEXT NOT NULL,
                        channel TEXT NOT NULL,
                        status TEXT NOT NULL,
                        details TEXT,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    """
                )
                cur.execute(
                    """
                    INSERT INTO airflow_alert_logs (dag_id, task_id, run_id, channel, status, details)
                    VALUES (%s, %s, %s, %s, %s, %s);
                    """,
                    (dag_id, task_id, run_id, channel, status, details),
                )
        conn.close()
    except Exception as exc:
        logger.warning("Impossible de journaliser l'alerte dans PostgreSQL : %s", exc)


def send_slack_failure_alert(context: dict[str, Any]) -> dict[str, Any]:
    """Envoie une notification Slack vers #alertes-airflow via webhook entrant."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else context.get("dag").dag_id
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    exception = str(context.get("exception", "Erreur non specifiee"))
    channel = os.getenv("SLACK_ALERT_CHANNEL", "#alertes-airflow")
    webhook_url = os.getenv("SLACK_WEBHOOK_URL", "").strip()

    payload = {
        "channel": channel,
        "username": "Airflow TA13 Bot",
        "text": (
            f":rotating_light: *Echec tache Apache Airflow (TA13)*\n"
            f"*DAG:* `{dag_id}`\n"
            f"*Tache:* `{task_id}`\n"
            f"*Run ID:* `{run_id}`\n"
            f"*Erreur:* `{exception}`\n"
            f"*Horodatage UTC:* {datetime.now(timezone.utc).isoformat()}"
        ),
    }

    if not webhook_url:
        msg = f"Mode simulation Slack ({channel}) : SLACK_WEBHOOK_URL non defini. Payload genere."
        logger.warning("[ALERTE SLACK SIMULEE] %s | %s", msg, json.dumps(payload, ensure_ascii=False))
        _record_alert_log(dag_id, task_id, run_id, f"slack:{channel}", "SIMULATED", payload["text"])
        return {"channel": channel, "status": "SIMULATED", "payload": payload}

    req = urllib.request.Request(
        webhook_url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            code = resp.getcode()
        logger.info("[ALERTE SLACK ENVOYEE] Canal %s (HTTP %s)", channel, code)
        _record_alert_log(dag_id, task_id, run_id, f"slack:{channel}", "SENT", f"HTTP {code}")
        return {"channel": channel, "status": "SENT", "http_status": code}
    except Exception as exc:
        logger.error("[ALERTE SLACK ERREUR] %s", exc)
        _record_alert_log(dag_id, task_id, run_id, f"slack:{channel}", "ERROR", str(exc))
        return {"channel": channel, "status": "ERROR", "error": str(exc)}


def send_email_failure_alert(context: dict[str, Any]) -> dict[str, Any]:
    """Envoie une alerte e-mail SMTP lors de l'echec d'une tache Airflow."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else context.get("dag").dag_id
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    exception = str(context.get("exception", "Erreur non specifiee"))

    recipient = os.getenv("ALERT_EMAIL_TO", os.getenv("AIRFLOW_ADMIN_EMAIL", "abdennasser.rebhi.ia@gmail.com"))
    smtp_host = os.getenv("SMTP_HOST", "").strip()
    smtp_port = int(os.getenv("SMTP_PORT", "587"))
    smtp_user = os.getenv("SMTP_USER", "").strip()
    smtp_password = os.getenv("SMTP_PASSWORD", "").strip()
    sender = os.getenv("SMTP_FROM", smtp_user or "airflow-ta13@local")

    subject = f"[TA13 Airflow Alert] Echec {dag_id}.{task_id}"
    body = (
        f"Une tache Apache Airflow a echoue dans le projet TA13 Qualite de l'air.\n\n"
        f"- DAG : {dag_id}\n"
        f"- Tache : {task_id}\n"
        f"- Run ID : {run_id}\n"
        f"- Erreur : {exception}\n"
        f"- UTC : {datetime.now(timezone.utc).isoformat()}\n"
    )

    if not smtp_host:
        logger.warning("[ALERTE EMAIL SIMULEE] Destinataire=%s | Sujet=%s", recipient, subject)
        _record_alert_log(dag_id, task_id, run_id, f"email:{recipient}", "SIMULATED", subject)
        return {"recipient": recipient, "status": "SIMULATED", "subject": subject}

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = recipient
    msg.set_content(body)

    try:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=10) as server:
            if smtp_port == 587:
                server.starttls()
            if smtp_user and smtp_password:
                server.login(smtp_user, smtp_password)
            server.send_message(msg)
        logger.info("[ALERTE EMAIL ENVOYEE] Destinataire=%s", recipient)
        _record_alert_log(dag_id, task_id, run_id, f"email:{recipient}", "SENT", subject)
        return {"recipient": recipient, "status": "SENT", "subject": subject}
    except Exception as exc:
        logger.error("[ALERTE EMAIL ERREUR] %s", exc)
        _record_alert_log(dag_id, task_id, run_id, f"email:{recipient}", "ERROR", str(exc))
        return {"recipient": recipient, "status": "ERROR", "error": str(exc)}


def notify_task_failure(context: dict[str, Any]) -> None:
    """Callback principal on_failure_callback : declenche Slack (#alertes-airflow) + Email."""
    send_slack_failure_alert(context)
    send_email_failure_alert(context)
