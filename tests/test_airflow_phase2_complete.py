"""Tests unitaires pour Backfill (KAN-20), Alertes (KAN-21) et MLflow Operator (KAN-22)."""

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_backfill_dag_idempotency_sql():
    p = ROOT / "airflow" / "dags" / "air_quality_backfill_dag.py"
    src = p.read_text(encoding="utf-8")
    ast.parse(src)
    assert "ON CONFLICT (period_date, sensor_id) DO UPDATE" in src
    assert "verify_no_duplicates" in src


def test_alerts_plugin_and_dag():
    p_plug = ROOT / "airflow" / "plugins" / "air_quality_alerts.py"
    p_dag = ROOT / "airflow" / "dags" / "air_quality_alert_test_dag.py"
    ast.parse(p_plug.read_text(encoding="utf-8"))
    ast.parse(p_dag.read_text(encoding="utf-8"))
    assert "#alertes-airflow" in p_plug.read_text(encoding="utf-8")
    assert "notify_task_failure" in p_dag.read_text(encoding="utf-8")


def test_mlflow_custom_operator():
    p_op = ROOT / "airflow" / "plugins" / "mlflow_operator.py"
    src = p_op.read_text(encoding="utf-8")
    tree = ast.parse(src)
    classes = {n.name for n in ast.walk(tree) if isinstance(n, ast.ClassDef)}
    assert "MLflowRegistryOperator" in classes
    assert "registered-models/create" in src
