"""
DAG de simulation d'echec pour valider les alertes Slack (#alertes-airflow) et Email - Projet TA13 (KAN-21).
"""

from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from air_quality_alerts import notify_task_failure


def simulate_critical_failure() -> None:
    raise RuntimeError("Echec simule volontairement pour valider les alertes Slack (#alertes-airflow) et Email (KAN-21).")


with DAG(
    dag_id="air_quality_alert_failure_test",
    description="DAG dedie a la simulation d'echec et au test des alertes Slack/Email (KAN-21)",
    default_args={
        "owner": "abdennasser",
        "retries": 0,
        "on_failure_callback": notify_task_failure,
    },
    schedule=None,
    start_date=datetime(2026, 12, 15),
    catchup=False,
    tags=["ta13", "air-quality", "phase-2", "kan-21", "alerts"],
) as dag:
    PythonOperator(
        task_id="simulate_failure_task",
        python_callable=simulate_critical_failure,
    )
