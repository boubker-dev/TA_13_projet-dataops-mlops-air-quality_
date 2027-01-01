"""Tests sans moteur Docker, sans requête réseau et sans identifiant du poste."""

import json
import os
from pathlib import Path
import runpy
import secrets
import shutil
import smtplib
import urllib.request
import subprocess
import sys
import unittest
from unittest.mock import MagicMock, patch

from scripts import validate_kan37 as checks

ROOT = Path(__file__).resolve().parents[1]


class HealthTests(unittest.TestCase):
    def responses(self, version=1, run="runA", end="2026-12-16T23:00:00Z", status="champion"):
        name = "air_quality_pm25_forecaster"
        return [
            b'{"statut":"ok"}', b'{"pret":true}',
            json.dumps({"pm25_prevu": 10, "model_name": name, "model_version": 1, "station": "Marrakech",
                        "derniere_mesure": "2026-12-16T22:00:00Z", "heure_prevue": end}).encode(),
            json.dumps({"regression": {"model_name": name, "model_version": 1,
                                        "disponible": True, "run_id": run}}).encode(),
            b"OK",
            json.dumps({"model_version": {"version": str(version), "name": name, "status": "READY",
                                           "run_id": "runA", "tags": [{"key": "statut", "value": status}]}}).encode(),
        ]

    @patch.object(checks, "fetch")
    def test_api_requires_same_champion(self, fetch):
        fetch.side_effect = self.responses()
        self.assertIn("version 1", checks.check_api())
        fetch.side_effect = self.responses(version=2)
        with self.assertRaisesRegex(checks.CheckError, "champion"):
            checks.check_api()

    @patch.object(checks, "fetch")
    def test_api_rejects_another_run_with_same_version(self, fetch):
        fetch.side_effect = self.responses(run="runB")
        with self.assertRaisesRegex(checks.CheckError, "champion"):
            checks.check_api()

    @patch.object(checks, "fetch")
    def test_api_rejects_ambiguous_versions(self, fetch):
        for position in (2, 3, 5):
            for invalid in (True, 1.5, 0):
                with self.subTest(position=position, invalid=invalid):
                    rows = self.responses()
                    body = json.loads(rows[position])
                    if position == 5:
                        body["model_version"]["version"] = invalid
                    else:
                        body.get("regression", body)["model_version"] = invalid
                    rows[position] = json.dumps(body).encode()
                    fetch.side_effect = rows
                    with self.assertRaises(checks.CheckError):
                        checks.check_api()

    @patch.object(checks, "fetch")
    def test_api_rejects_wrong_horizon(self, fetch):
        fetch.side_effect = self.responses(end="2026-12-17T00:00:00Z")
        with self.assertRaisesRegex(checks.CheckError, "horizon"):
            checks.check_api()

    @patch.object(checks, "fetch")
    def test_mlflow_rejects_unvalidated_alias(self, fetch):
        fetch.side_effect = self.responses(status="candidat")[-2:]
        with self.assertRaisesRegex(checks.CheckError, "KAN-28"):
            checks.check_mlflow()

    @patch.dict(os.environ, {"AIRFLOW_ADMIN_PASSWORD": "fictif"}, clear=True)
    @patch.object(checks, "fetch")
    def test_airflow_rejects_dag_import_errors(self, fetch):
        fetch.side_effect = [
            b'{"metadatabase":{"status":"healthy"},"scheduler":{"status":"healthy"}}',
            json.dumps({"dags": [{"dag_id": k, "is_active": True} for k in checks.DAGS]}).encode(),
            b'{"total_entries":1}',
        ]
        with self.assertRaisesRegex(checks.CheckError, "import"):
            checks.check_airflow()


class AlertTests(unittest.TestCase):
    def setUp(self):
        with patch.dict(sys.modules, {"psycopg2": MagicMock()}):
            self.plugin = runpy.run_path(str(ROOT / "airflow/plugins/air_quality_alerts.py"))
        self.context = {"task_instance": MagicMock(dag_id="kan37", task_id="smoke")}
        self.email = self.plugin["send_email_failure_alert"]
        self.slack = self.plugin["send_slack_failure_alert"]

    @patch.object(smtplib, "SMTP")
    @patch.object(urllib.request, "urlopen")
    def test_no_implicit_destination(self, urlopen, smtp):
        with patch.dict(os.environ, {"SMTP_HOST": "smtp.invalid",
                                     "AIRFLOW_ADMIN_EMAIL": "admin@example.invalid"}, clear=True):
            self.assertEqual(self.email(self.context)["status"], "SIMULATED")
            self.assertEqual(self.slack(self.context)["status"], "SIMULATED")
        urlopen.assert_not_called()
        smtp.assert_not_called()

    @patch.object(smtplib, "SMTP")
    @patch.object(urllib.request, "urlopen")
    def test_configured_channels_with_mock_transports(self, urlopen, smtp):
        urlopen.return_value.__enter__.return_value.getcode.return_value = 200
        config = {"SLACK_WEBHOOK_URL": "https://example.invalid/kan37",
                  "SMTP_HOST": "smtp.invalid", "SMTP_FROM": "",
                  "SMTP_USER": "kan37@example.invalid", "ALERT_EMAIL_TO": "test@example.invalid"}
        with patch.dict(os.environ, config, clear=True):
            self.assertEqual(self.email(self.context)["status"], "SENT")
            self.assertEqual(self.slack(self.context)["status"], "SENT")
        server = smtp.return_value.__enter__.return_value
        server.starttls.assert_called_once()
        message = server.send_message.call_args.args[0]
        self.assertEqual(message["From"], config["SMTP_USER"])
        self.assertEqual(message["To"], config["ALERT_EMAIL_TO"])
        urlopen.assert_called_once()


@unittest.skipUnless(shutil.which("docker"), "Docker Compose requis pour interpréter le YAML")
class ComposeTests(unittest.TestCase):
    def render(self, *files):
        env = dict(os.environ, POSTGRES_USER="ta13", POSTGRES_DB="air_quality",
                   MLFLOW_DB_USER="mlflow", SLACK_WEBHOOK_URL="https://example.invalid/test",
                   SMTP_HOST="smtp.invalid", ALERT_EMAIL_TO="test@example.invalid")
        for key in ("POSTGRES_PASSWORD", "AIRFLOW_DB_PASSWORD", "AIRFLOW_ADMIN_PASSWORD",
                    "MLFLOW_DB_PASSWORD", "SMTP_PASSWORD"):
            env[key] = secrets.token_hex(16)
        command = ["docker", "compose", "--env-file", ".env.example"]
        for path in files:
            command.extend(["-f", path])
        result = subprocess.run(command + ["config", "--format", "json"], cwd=ROOT, env=env,
                                capture_output=True, check=True, timeout=45)
        return json.loads(result.stdout)

    def test_scheduler_and_mlflow(self):
        merged = self.render("docker-compose.yml", "mlops/airflow/docker-compose.airflow-ml.yml")
        ml = self.render("mlops/docker-compose.yml")
        self.assertTrue(merged["networks"]["mlops"]["external"])
        self.assertEqual(merged["networks"]["mlops"]["name"],
                         ml["networks"]["air-quality-network"]["name"])
        services = merged["services"]
        scheduler = services["airflow-scheduler"]
        self.assertIn("mlops", scheduler["networks"])
        self.assertEqual(scheduler["environment"]["MLFLOW_TRACKING_URI"], "http://mlflow:5000")
        for service in ("airflow-scheduler", "airflow-webserver", "airflow-init"):
            conf = services[service]
            self.assertEqual(conf["environment"]["AIR_QUALITY_PROJECT_ROOT"], "/opt/airflow")
            mounts = {m["target"]: m for m in conf["volumes"]}
            self.assertTrue(mounts["/opt/airflow/dataops"]["read_only"])
            if service != "airflow-scheduler":
                self.assertNotIn("SMTP_PASSWORD", conf["environment"])
                self.assertNotIn("SLACK_WEBHOOK_URL", conf["environment"])
        self.assertEqual(scheduler["environment"]["SMTP_HOST"], "smtp.invalid")
        self.assertEqual(scheduler["environment"]["SLACK_WEBHOOK_URL"], "https://example.invalid/test")
        self.assertNotIn("|| true", services["airflow-init"]["command"][-1])

    def test_spark_uses_internal_network_and_broker(self):
        services = self.render("docker-compose.yml")["services"]
        spark = services["spark"]
        network = "air-quality-network"
        for name in ("spark", "kafka", "postgres"):
            self.assertIn(network, services[name]["networks"])
        env = spark["environment"]
        listeners = services["kafka"]["environment"]["KAFKA_ADVERTISED_LISTENERS"]
        internal = next(s for s in listeners.split(",") if s.startswith("INTERNAL://"))
        self.assertEqual(env["KAFKA_BOOTSTRAP_SERVERS"], internal.split("://", 1)[1])
        self.assertEqual(env["POSTGRES_HOST"], "postgres")
        self.assertTrue(env["POSTGRES_PASSWORD"] == services["postgres"]["environment"]["POSTGRES_PASSWORD"])
        command = " ".join(spark["command"])
        self.assertIn("exec /opt/spark/bin/spark-class", command)
        self.assertNotIn("tail -f", command)

    def test_base_postgres_scripts(self):
        services = self.render("docker-compose.yml")["services"]
        scripts = [m for m in services["postgres"]["volumes"]
                   if m["target"].startswith("/docker-entrypoint-initdb.d/")]
        self.assertEqual({Path(m["target"]).name for m in scripts},
                         {"01_etl.sql", "02_openaq.sql", "03_catalog.sql"})
        self.assertTrue(all(m["read_only"] and Path(m["source"]).is_file() for m in scripts))
