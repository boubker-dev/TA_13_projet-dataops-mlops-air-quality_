"""Exécute l'écran DataOps sans navigateur, réseau, .env ni service externe."""

import os
import runpy
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch


APP = Path(__file__).resolve().parents[1] / "dashboard" / "dataops_app.py"


class DashboardTest(unittest.TestCase):
    def run_app(self, **env):
        modules = {name: MagicMock() for name in (
            "streamlit", "pandas", "requests", "dotenv", "sqlalchemy", "sqlalchemy.engine"
        )}
        self.ui = modules["streamlit"]
        self.ui.sidebar.button.return_value = False
        self.columns = [MagicMock() for _ in range(8)]
        self.ui.columns.side_effect = [self.columns[:2], self.columns[2:4], self.columns[4:]]
        self.get = modules["requests"].get
        dags = MagicMock(status_code=200)
        dags.json.return_value = {"dags": [{}], "total_entries": 3}
        self.get.side_effect = [dags, MagicMock(status_code=403)]
        modules["sqlalchemy.engine"].URL.create.side_effect = lambda driver, **kw: SimpleNamespace(**kw)
        def engine(url, **kw):
            result = MagicMock(url=url)
            connection = result.connect.return_value.__enter__.return_value
            connection.execute.side_effect = RuntimeError("secret-sql")
            return result

        modules["sqlalchemy"].create_engine.side_effect = engine
        modules["pandas"].DataFrame.side_effect = lambda rows: rows
        with patch.dict(os.environ, env, clear=True), patch.dict(sys.modules, modules), \
                patch("socket.create_connection") as self.tcp:
            result = runpy.run_path(str(APP))
        self.status = {row["Composant"]: row for row in result["status_df"]}

    def test_compose_and_no_spark_port(self):
        self.run_app(POSTGRES_PORT="15432", AIRFLOW_WEB_PORT="18080",
                     AIRFLOW_ADMIN_USER="local", AIRFLOW_ADMIN_PASSWORD="secret-local")
        self.get.assert_any_call("http://127.0.0.1:18080/api/v1/dags",
                                 auth=("local", "secret-local"), timeout=2)
        self.assertEqual(self.status["PostgreSQL"]["Endpoint"], "127.0.0.1:15432")
        self.tcp.assert_called_once_with(("127.0.0.1", 9092), timeout=1.5)
        self.assertEqual(self.status["Spark"]["Statut"], "Non sondé")

    def test_unavailable_metrics_and_no_error_leak(self):
        self.run_app()
        self.assertEqual(self.status["Airflow"]["Statut"], "Accès partiel")
        self.columns[4].metric.assert_called_once_with("DAGs déclarés", 3)
        for i in (0, 1, 2, 3, 5, 6, 7):
            self.assertEqual(self.columns[i].metric.call_args.args[1], "N/A")
        self.assertNotIn("secret-sql", str(self.ui.sidebar.warning.call_args_list))

    def test_custom_api_and_spark_probe(self):
        self.run_app(AIRFLOW_API_URL="https://airflow.example/api/v1/",
                     AIRFLOW_ADMIN_PASSWORD="secret-local", SPARK_PORT="9095")
        self.get.assert_any_call("https://airflow.example/api/v1/dags",
                                 auth=("admin", ""), timeout=2)
        self.tcp.assert_any_call(("127.0.0.1", 9095), timeout=1.5)
        self.assertEqual(self.status["Spark"]["Endpoint"], "127.0.0.1:9095")
