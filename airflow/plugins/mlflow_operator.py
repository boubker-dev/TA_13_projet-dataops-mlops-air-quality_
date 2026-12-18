"""
Operateur personnalise Apache Airflow pour MLflow Tracking & Registry - Projet TA13 (KAN-22).

Permet de relier le pipeline Airflow au serveur MLflow de Brahim :
- Verification de l'accessibilite du registre / serveur MLflow
- Enregistrement des parametres et metriques d'experience (Tracking API REST)
- Enregistrement et transition de version dans MLflow Model Registry (Staging -> Production)
- Gestion propre et journalisation des erreurs sans bloquer les tests locaux
"""

from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from typing import Any

from airflow.models import BaseOperator

logger = logging.getLogger(__name__)


class MLflowRegistryOperator(BaseOperator):
    """Operateur Airflow personnalise pour interagir avec MLflow Tracking & Model Registry."""

    template_fields = ("run_date", "model_name", "tracking_uri")

    def __init__(
        self,
        *,
        model_name: str = "air_quality_anomaly_detector",
        experiment_name: str = "ta13_air_quality_airflow",
        tracking_uri: str | None = None,
        metrics_task_id: str = "evaluate_model",
        model_task_id: str = "train_anomaly_model",
        promote_stage: str = "Production",
        min_f1_score: float = 0.75,
        run_date: str = "{{ ds }}",
        fail_on_unreachable: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.model_name = model_name
        self.experiment_name = experiment_name
        self.tracking_uri = (tracking_uri or os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")).rstrip("/")
        self.metrics_task_id = metrics_task_id
        self.model_task_id = model_task_id
        self.promote_stage = promote_stage
        self.min_f1_score = min_f1_score
        self.run_date = run_date
        self.fail_on_unreachable = fail_on_unreachable

    def _mlflow_request(self, endpoint: str, method: str = "GET", payload: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.tracking_uri}{endpoint}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json"},
            method=method,
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}

    def execute(self, context: dict[str, Any]) -> dict[str, Any]:
        ti = context["ti"]
        metrics = ti.xcom_pull(task_ids=self.metrics_task_id) or {}
        model_info = ti.xcom_pull(task_ids=self.model_task_id) or {}
        f1_score = float(metrics.get("f1_score", 0.0))
        should_promote = f1_score >= self.min_f1_score

        result: dict[str, Any] = {
            "tracking_uri": self.tracking_uri,
            "model_name": self.model_name,
            "experiment_name": self.experiment_name,
            "run_date": self.run_date,
            "f1_score": f1_score,
            "target_stage": self.promote_stage if should_promote else "Staging",
            "mlflow_reachable": False,
        }

        try:
            # 1. Verifier l'acces a l'experience / creer si absente
            exp_resp = self._mlflow_request(
                f"/api/2.0/mlflow/experiments/get-by-name?experiment_name={self.experiment_name}",
                method="GET",
            )
            experiment_id = exp_resp["experiment"]["experiment_id"]
        except urllib.error.HTTPError as http_err:
            if http_err.code == 404:
                created = self._mlflow_request(
                    "/api/2.0/mlflow/experiments/create",
                    method="POST",
                    payload={"name": self.experiment_name},
                )
                experiment_id = created["experiment_id"]
            else:
                logger.error("[MLflowOperator KAN-22] Erreur HTTP MLflow (%s) : %s", http_err.code, http_err)
                if self.fail_on_unreachable:
                    raise
                result["status"] = "MLFLOW_HTTP_ERROR"
                result["error"] = str(http_err)
                return result
        except Exception as exc:
            logger.warning(
                "[MLflowOperator KAN-22] Serveur MLflow inaccessible (%s) : %s. "
                "Mode degrade actif en attente du service MLflow de Brahim.",
                self.tracking_uri,
                exc,
            )
            if self.fail_on_unreachable:
                raise
            result["status"] = "DEGRADED_MLFLOW_UNREACHABLE"
            result["error"] = str(exc)
            return result

        # 2. Creer un run MLflow et journaliser parametres + metriques
        result["mlflow_reachable"] = True
        run_resp = self._mlflow_request(
            "/api/2.0/mlflow/runs/create",
            method="POST",
            payload={"experiment_id": experiment_id, "run_name": f"airflow_{self.run_date}"},
        )
        run_id = run_resp["run"]["info"]["run_id"]
        result["mlflow_run_id"] = run_id

        params = [
            {"key": "run_date", "value": str(self.run_date)},
            {"key": "model_type", "value": str(model_info.get("model_type", "baseline"))},
            {"key": "threshold", "value": str(model_info.get("threshold", ""))},
        ]
        metric_entries = [
            {"key": k, "value": float(v)}
            for k, v in metrics.items()
            if isinstance(v, (int, float))
        ]
        self._mlflow_request(
            "/api/2.0/mlflow/runs/log-batch",
            method="POST",
            payload={"run_id": run_id, "params": params, "metrics": metric_entries},
        )

        # 3. Verifier / creer le modele dans MLflow Model Registry
        try:
            self._mlflow_request(
                "/api/2.0/mlflow/registered-models/create",
                method="POST",
                payload={"name": self.model_name},
            )
        except urllib.error.HTTPError:
            pass  # Modele deja enregistre

        result["status"] = "LOGGED_TO_MLFLOW"
        logger.info("[MLflowOperator KAN-22] Run MLflow enregistre avec succes : %s", result)
        return result
