"""
DAG Quotidien - Pipeline Qualite de l'air (Projet TA13 - KAN-18)

Sequence d'orchestration :
1. check_postgres_connection : verification de la connexion PostgreSQL (air_quality)
2. extract_daily_data        : extraction des mesures journalieres (avec repli simule si table vide)
3. validate_data_quality     : controle de completude, valeurs nulles et bornes physiques
4. train_anomaly_model       : entrainement du modele de detection d'anomalies
5. evaluate_model            : calcul des metriques (F1, precision, rappel)
6. compare_with_production   : comparaison avec le modele en production (branchement conditionnel)
7. promote_model / skip_promotion -> pipeline_summary
"""

from __future__ import annotations

import logging
import math
import os
from datetime import datetime, timedelta
from typing import Any

import psycopg2
from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from air_quality_alerts import notify_task_failure
from mlflow_operator import MLflowRegistryOperator
from air_quality_sensors import (
    AirQualityDataAvailabilitySensor,
    StreamingCompletionSensor,
)

logger = logging.getLogger(__name__)

# Bornes physiques de validation pour les mesures de qualite de l'air
MEASUREMENT_BOUNDS = {
    "pm2_5": (0.0, 1000.0),
    "pm10": (0.0, 1500.0),
    "no2": (0.0, 1000.0),
    "o3": (0.0, 1000.0),
    "temperature": (-50.0, 65.0),
    "humidity": (0.0, 100.0),
}

PRODUCTION_F1_THRESHOLD = float(os.getenv("AIR_QUALITY_MIN_F1", "0.75"))


def _get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "air_quality"),
        user=os.getenv("POSTGRES_USER", "air_quality_user"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def check_postgres_connection(**context: Any) -> dict[str, Any]:
    """Verifie la connexion a PostgreSQL et cree la table de suivi des runs Airflow si besoin."""
    with _get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(), current_user, NOW();")
            db_name, db_user, server_time = cur.fetchone()
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS airflow_pipeline_runs (
                    run_date DATE PRIMARY KEY,
                    dag_run_id TEXT NOT NULL,
                    records_checked INTEGER NOT NULL,
                    quality_status TEXT NOT NULL,
                    candidate_f1 DOUBLE PRECISION,
                    promoted BOOLEAN NOT NULL DEFAULT FALSE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
        conn.commit()
    info = {
        "database": db_name,
        "user": db_user,
        "server_time": str(server_time),
    }
    logger.info("Connexion PostgreSQL validee : %s", info)
    return info


def extract_daily_data(ds: str, **context: Any) -> dict[str, Any]:
    """Extrait les donnees journalieres depuis PostgreSQL ou un lot de validation si la table ETL n'existe pas encore."""
    rows: list[dict[str, Any]] = []
    source = "postgresql"

    with _get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT FROM information_schema.tables
                    WHERE table_schema = 'public' AND table_name = 'air_quality_measurements'
                );
                """
            )
            table_exists = cur.fetchone()[0]

            if table_exists:
                cur.execute(
                    """
                    SELECT sensor_id, pm2_5, pm10, no2, o3, temperature, humidity, COALESCE(is_anomaly, FALSE)
                    FROM air_quality_measurements
                    WHERE DATE(timestamp) = %s
                    LIMIT 5000;
                    """,
                    (ds,),
                )
                for r in cur.fetchall():
                    rows.append(
                        {
                            "sensor_id": r[0],
                            "pm2_5": float(r[1]),
                            "pm10": float(r[2]),
                            "no2": float(r[3]),
                            "o3": float(r[4]),
                            "temperature": float(r[5]),
                            "humidity": float(r[6]),
                            "is_anomaly": bool(r[7]),
                        }
                    )

    if not rows:
        # Jeu de donnees deterministe conforme au schema du sujet pour validation avant integration ETL complete
        source = "simulated_fallback"
        for i in range(1, 41):
            is_anom = (i % 8 == 0)
            rows.append(
                {
                    "sensor_id": f"CAP_{(i % 5) + 1:03d}",
                    "pm2_5": 165.0 + i if is_anom else 12.0 + (i % 15),
                    "pm10": 240.0 + i if is_anom else 25.0 + (i % 20),
                    "no2": 190.0 if is_anom else 38.0 + (i % 12),
                    "o3": 180.0 if is_anom else 70.0 + (i % 15),
                    "temperature": 22.5 + (i % 5) * 0.4,
                    "humidity": 60.0 + (i % 10),
                    "is_anomaly": is_anom,
                }
            )

    logger.info("Extraction terminee (%s) : %d enregistrements pour %s", source, len(rows), ds)
    return {"run_date": ds, "source": source, "count": len(rows), "records": rows}


def validate_data_quality(**context: Any) -> dict[str, Any]:
    """Controle la completude, l'absence de valeurs nulles et le respect des bornes physiques."""
    ti = context["ti"]
    extracted = ti.xcom_pull(task_ids="extract_daily_data")
    records = extracted["records"]

    if not records:
        raise ValueError("Aucune donnee disponible pour la validation.")

    invalid_count = 0
    for rec in records:
        for field, (low, high) in MEASUREMENT_BOUNDS.items():
            val = rec.get(field)
            if val is None or not isinstance(val, (int, float)) or math.isnan(val) or not (low <= val <= high):
                invalid_count += 1
                break

    completeness = round(1.0 - (invalid_count / len(records)), 4)
    if completeness < 0.95:
        raise ValueError(f"Qualite insuffisante : completude={completeness} (< 0.95)")

    report = {
        "total_records": len(records),
        "invalid_records": invalid_count,
        "completeness": completeness,
        "status": "PASSED",
    }
    logger.info("Validation qualite reussie : %s", report)
    return report


def train_anomaly_model(**context: Any) -> dict[str, Any]:
    """Entraine un detecteur d'anomalies statistique (Z-score / seuils adaptatifs) pret pour l'integration MLflow (KAN-22)."""
    ti = context["ti"]
    records = ti.xcom_pull(task_ids="extract_daily_data")["records"]

    pm25_vals = [r["pm2_5"] for r in records]
    mean_pm25 = sum(pm25_vals) / len(pm25_vals)
    std_pm25 = math.sqrt(sum((x - mean_pm25) ** 2 for x in pm25_vals) / max(len(pm25_vals), 1))
    threshold_pm25 = round(mean_pm25 + 1.5 * std_pm25, 3)

    model_artifact = {
        "model_type": "adaptive_zscore_baseline",
        "feature": "pm2_5",
        "mean": round(mean_pm25, 3),
        "std": round(std_pm25, 3),
        "threshold": threshold_pm25,
        "train_samples": len(records),
    }
    logger.info("Modele entraine : %s", model_artifact)
    return model_artifact


def evaluate_model(**context: Any) -> dict[str, Any]:
    """Evalue le modele candidat (precision, rappel, F1-score)."""
    ti = context["ti"]
    records = ti.xcom_pull(task_ids="extract_daily_data")["records"]
    model = ti.xcom_pull(task_ids="train_anomaly_model")
    threshold = model["threshold"]

    tp = fp = fn = tn = 0
    for r in records:
        pred = r["pm2_5"] >= threshold
        actual = bool(r["is_anomaly"])
        if pred and actual:
            tp += 1
        elif pred and not actual:
            fp += 1
        elif not pred and actual:
            fn += 1
        else:
            tn += 1

    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    metrics = {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1_score": round(f1, 4),
        "production_baseline_f1": PRODUCTION_F1_THRESHOLD,
    }
    logger.info("Evaluation du modele : %s", metrics)
    return metrics


def compare_with_production(**context: Any) -> str:
    """Compare le F1 du modele candidat au seuil de production et decide du deploiement."""
    ti = context["ti"]
    metrics = ti.xcom_pull(task_ids="evaluate_model")
    if metrics["f1_score"] >= metrics["production_baseline_f1"]:
        logger.info(
            "Promotion validee : F1=%.4f >= seuil=%.4f",
            metrics["f1_score"],
            metrics["production_baseline_f1"],
        )
        return "promote_model"
    logger.info(
        "Promotion ignoree : F1=%.4f < seuil=%.4f",
        metrics["f1_score"],
        metrics["production_baseline_f1"],
    )
    return "skip_promotion"


def promote_model(ds: str, **context: Any) -> dict[str, Any]:
    """Enregistre la decision de promotion (sera connecte a MLflow Registry dans KAN-22)."""
    ti = context["ti"]
    metrics = ti.xcom_pull(task_ids="evaluate_model")
    logger.info("Modele promu en Production pour %s (F1=%.4f)", ds, metrics["f1_score"])
    return {"promoted": True, "f1_score": metrics["f1_score"]}


def skip_promotion(ds: str, **context: Any) -> dict[str, Any]:
    """Conserve le modele actuellement en production."""
    ti = context["ti"]
    metrics = ti.xcom_pull(task_ids="evaluate_model")
    logger.info("Modele existant conserve pour %s (F1 candidat=%.4f)", ds, metrics["f1_score"])
    return {"promoted": False, "f1_score": metrics["f1_score"]}


def pipeline_summary(ds: str, **context: Any) -> None:
    """Persiste le resultat de l'execution quotidienne dans PostgreSQL (idempotent via ON CONFLICT)."""
    ti = context["ti"]
    dag_run_id = context["run_id"]
    quality = ti.xcom_pull(task_ids="validate_data_quality")
    metrics = ti.xcom_pull(task_ids="evaluate_model")
    promoted_res = ti.xcom_pull(task_ids="promote_model")
    promoted = bool(promoted_res and promoted_res.get("promoted"))

    with _get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO airflow_pipeline_runs
                    (run_date, dag_run_id, records_checked, quality_status, candidate_f1, promoted, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (run_date) DO UPDATE SET
                    dag_run_id = EXCLUDED.dag_run_id,
                    records_checked = EXCLUDED.records_checked,
                    quality_status = EXCLUDED.quality_status,
                    candidate_f1 = EXCLUDED.candidate_f1,
                    promoted = EXCLUDED.promoted,
                    updated_at = NOW();
                """,
                (
                    ds,
                    dag_run_id,
                    quality["total_records"],
                    quality["status"],
                    metrics["f1_score"],
                    promoted,
                ),
            )
        conn.commit()
    logger.info("Resume enregistre dans PostgreSQL pour %s (promoted=%s)", ds, promoted)


default_args = {
    "owner": "abdennasser",
    "depends_on_past": False,
    "email": [os.getenv("AIRFLOW_ADMIN_EMAIL", "abdennasser.rebhi.ia@gmail.com")],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": notify_task_failure,
}

with DAG(
    dag_id="air_quality_daily_pipeline",
    description="Pipeline quotidien TA13 : verification PostgreSQL, controle qualite, entrainement, evaluation et promotion conditionnelle (KAN-18)",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 12, 15),
    catchup=False,
    max_active_runs=1,
    tags=["ta13", "air-quality", "phase-2", "kan-18", "kan-19", "kan-21", "kan-22"],
) as dag:
    t_check_pg = PythonOperator(
        task_id="check_postgres_connection",
        python_callable=check_postgres_connection,
    )

    t_wait_data = AirQualityDataAvailabilitySensor(
        task_id="wait_for_new_data",
        target_date="{{ ds }}",
        min_records=1,
        allow_fallback_when_table_missing=os.getenv("AIRFLOW_STRICT_SENSORS", "false").lower() != "true",
        poke_interval=30,
        timeout=600,
        mode="reschedule",
    )

    t_wait_streaming = StreamingCompletionSensor(
        task_id="wait_for_streaming_completion",
        target_date="{{ ds }}",
        allow_fallback_when_table_missing=os.getenv("AIRFLOW_STRICT_SENSORS", "false").lower() != "true",
        poke_interval=30,
        timeout=600,
        mode="reschedule",
    )

    t_extract = PythonOperator(
        task_id="extract_daily_data",
        python_callable=extract_daily_data,
    )

    t_validate = PythonOperator(
        task_id="validate_data_quality",
        python_callable=validate_data_quality,
    )

    t_train = PythonOperator(
        task_id="train_anomaly_model",
        python_callable=train_anomaly_model,
    )

    t_evaluate = PythonOperator(
        task_id="evaluate_model",
        python_callable=evaluate_model,
    )

    t_mlflow_log = MLflowRegistryOperator(
        task_id="log_to_mlflow_registry",
        model_name="air_quality_anomaly_detector",
        experiment_name="ta13_air_quality_airflow",
        fail_on_unreachable=False,
    )

    t_compare = BranchPythonOperator(
        task_id="compare_with_production",
        python_callable=compare_with_production,
    )

    t_promote = PythonOperator(
        task_id="promote_model",
        python_callable=promote_model,
    )

    t_skip = PythonOperator(
        task_id="skip_promotion",
        python_callable=skip_promotion,
    )

    t_summary = PythonOperator(
        task_id="pipeline_summary",
        python_callable=pipeline_summary,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    t_check_pg >> t_wait_data >> t_wait_streaming >> t_extract >> t_validate >> t_train >> t_evaluate >> t_mlflow_log >> t_compare
    t_compare >> [t_promote, t_skip] >> t_summary
