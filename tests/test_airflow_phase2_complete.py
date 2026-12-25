"""Tests unitaires complets Phase 2 : Backfill (KAN-20), Alertes (KAN-21) et MLflow Operator (KAN-22)."""

import ast
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class TestAirflowPhase2Complete(unittest.TestCase):
    """Vérifie la structure et les invariants clés des livrables Airflow Phase 2."""

    def test_backfill_dag_idempotency_sql(self) -> None:
        p = ROOT / "airflow" / "dags" / "air_quality_backfill_dag.py"
        src = p.read_text(encoding="utf-8")
        ast.parse(src)
        self.assertIn("ON CONFLICT (period_date, sensor_id) DO UPDATE", src)
        self.assertIn("verify_no_duplicates", src)

    def test_alerts_plugin_and_dag(self) -> None:
        p_plug = ROOT / "airflow" / "plugins" / "air_quality_alerts.py"
        p_dag = ROOT / "airflow" / "dags" / "air_quality_alert_test_dag.py"
        plug_src = p_plug.read_text(encoding="utf-8")
        dag_src = p_dag.read_text(encoding="utf-8")
        ast.parse(plug_src)
        ast.parse(dag_src)
        self.assertIn("#alertes-airflow", plug_src)
        self.assertIn("SLACK_WEBHOOK_URL", plug_src)
        self.assertIn("notify_task_failure", dag_src)

    def test_mlflow_custom_operator_and_daily_integration(self) -> None:
        p_op = ROOT / "airflow" / "plugins" / "mlflow_operator.py"
        op_src = p_op.read_text(encoding="utf-8")
        tree = ast.parse(op_src)
        classes = {n.name for n in ast.walk(tree) if isinstance(n, ast.ClassDef)}
        self.assertIn("MLflowRegistryOperator", classes)
        self.assertIn("registered-models/create", op_src)
        self.assertIn("MLFLOW_TRACKING_URI", op_src)

        p_daily = ROOT / "airflow" / "dags" / "air_quality_daily_dag.py"
        daily_src = p_daily.read_text(encoding="utf-8")
        ast.parse(daily_src)
        self.assertIn("MLflowRegistryOperator", daily_src)
        self.assertIn("log_to_mlflow_registry", daily_src)


if __name__ == "__main__":
    unittest.main()
