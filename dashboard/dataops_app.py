from __future__ import annotations

import os
import socket
from urllib.parse import urlsplit

import pandas as pd
import requests
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

load_dotenv()

st.set_page_config(
    page_title="DataOps Monitoring (KAN-35)",
    page_icon="⚙️",
    layout="wide",
)

st.title("⚙️ DataOps Monitoring — Supervision des Pipelines (KAN-35)")

if st.sidebar.button("Rafraîchir les métriques"):
    st.cache_data.clear()
    st.rerun()


def build_engine():
    url = os.getenv("DATABASE_URL")
    if not url:
        url = URL.create(
            "postgresql+psycopg2",
            username=os.getenv("POSTGRES_USER", "air_quality_user"),
            password=os.getenv("POSTGRES_PASSWORD"),
            host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
            port=int(os.getenv("POSTGRES_PORT") or "5432"),
            database=os.getenv("POSTGRES_DB", "air_quality"),
        )
    return create_engine(url, pool_pre_ping=True)


def check_tcp(host: str, port: str, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except (OSError, ValueError, OverflowError):
        return False


# ---------------------------------------------------------
# 1. COLLECTE RÉELLE : POSTGRESQL & DATA QUALITY
# ---------------------------------------------------------
pg_available = False
pg_endpoint = "N/A"
messages_processed = 0
completeness_pct = 0.0
duplicates_count = 0

try:
    engine = build_engine()
    pg_endpoint = f"{engine.url.host or 'local'}:{engine.url.port or 5432}"
    with engine.connect() as conn:
        row = conn.execute(
            text("""
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT (sensor_id, timestamp)) AS distinct_rows,
                    COUNT(pm2_5) AS non_null_pm25,
                    COUNT(pm10) AS non_null_pm10,
                    COUNT(no2) AS non_null_no2,
                    COUNT(o3) AS non_null_o3
                FROM public.air_quality_measurements
            """)
        ).mappings().one()
        messages_processed = int(row["total_rows"] or 0)
        distinct_rows = int(row["distinct_rows"] or 0)
        duplicates_count = max(0, messages_processed - distinct_rows)

        if messages_processed > 0:
            non_null_cells = (
                int(row["non_null_pm25"] or 0)
                + int(row["non_null_pm10"] or 0)
                + int(row["non_null_no2"] or 0)
                + int(row["non_null_o3"] or 0)
            )
            completeness_pct = round((non_null_cells / (messages_processed * 4)) * 100, 1)
        pg_available = True
except Exception:
    st.sidebar.warning("Mesures indisponibles. Vérifiez la connexion PostgreSQL et la table ETL.")

# ---------------------------------------------------------
# 2. COLLECTE RÉELLE : AIRFLOW (API REST)
# ---------------------------------------------------------
airflow_port = os.getenv("AIRFLOW_WEB_PORT") or "8080"
airflow_url = (os.getenv("AIRFLOW_API_URL") or f"http://127.0.0.1:{airflow_port}/api/v1").rstrip("/")

airflow_endpoint = "N/A"
airflow_available = False
runs_available = False
dags_count = 0
dag_success = 0
dag_failed = 0
last_run_date = "N/A"
avg_duration_sec = "N/A"

try:
    api = urlsplit(airflow_url)
    airflow_endpoint = f"{api.hostname}:{api.port or (443 if api.scheme == 'https' else 80)}"
    # Ne pas envoyer par défaut les identifiants Compose à un serveur distant.
    local_api = api.hostname in {"127.0.0.1", "localhost", "::1"}
    airflow_user = os.getenv("AIRFLOW_USER") or (os.getenv("AIRFLOW_ADMIN_USER") if local_api else None) or "admin"
    airflow_pass = os.getenv("AIRFLOW_PASSWORD") or (os.getenv("AIRFLOW_ADMIN_PASSWORD", "") if local_api else "")
    resp_dags = requests.get(
        f"{airflow_url}/dags",
        auth=(airflow_user, airflow_pass),
        timeout=2,
    )
    if resp_dags.status_code == 200:
        payload = resp_dags.json()
        dags_count = payload.get("total_entries", len(payload["dags"]))
        airflow_available = True

        resp_runs = requests.get(
            f"{airflow_url}/dags/~/dagRuns?limit=100&order_by=-execution_date",
            auth=(airflow_user, airflow_pass),
            timeout=2,
        )
        if resp_runs.status_code == 200:
            runs = resp_runs.json()["dag_runs"]
            dag_success = sum(1 for r in runs if r.get("state") == "success")
            dag_failed = sum(1 for r in runs if r.get("state") == "failed")
            if runs:
                last_run_date = (runs[0].get("execution_date") or "N/A")[:19]
                durations = []
                for r in runs:
                    if r.get("start_date") and r.get("end_date"):
                        dt = pd.to_datetime(r["end_date"]) - pd.to_datetime(r["start_date"])
                        durations.append(dt.total_seconds())
                if durations:
                    avg_duration_sec = round(sum(durations) / len(durations), 2)
            runs_available = True
except Exception:
    st.sidebar.warning("Collecte Airflow incomplète. Vérifiez l’API et les identifiants.")

# ---------------------------------------------------------
# 3. VÉRIFICATION DISPONIBILITÉ KAFKA & SPARK
# ---------------------------------------------------------
kafka_host = os.getenv("KAFKA_HOST", "127.0.0.1")
kafka_port = os.getenv("KAFKA_PORT") or "9092"
kafka_available = check_tcp(kafka_host, kafka_port)

spark_host = os.getenv("SPARK_HOST", "127.0.0.1")
spark_port = os.getenv("SPARK_PORT", "").strip()
spark_available = check_tcp(spark_host, spark_port) if spark_port else None

# ---------------------------------------------------------
# AFFICHAGE PRINCIPAL (Structure visuelle Étape 8.4)
# ---------------------------------------------------------
col1, col2 = st.columns(2)
col1.metric("Pipelines réussis (Airflow)", dag_success if runs_available else "N/A")
col2.metric("Pipelines échoués (Airflow)", dag_failed if runs_available else "N/A")

col3, col4 = st.columns(2)
col3.metric("Messages traités (PostgreSQL)", f"{messages_processed:,}".replace(",", " ") if pg_available else "N/A")
col4.metric("Complétude des données", f"{completeness_pct}%" if pg_available and messages_processed else "N/A")

st.divider()

# Détails Airflow & Data Quality (Étapes 8.1 & 8.2)
st.subheader("📊 Métriques détaillées des traitements")
d1, d2, d3, d4 = st.columns(4)
d1.metric("DAGs déclarés", dags_count if airflow_available else "N/A")
d2.metric("Durée moyenne DAG (s)", avg_duration_sec if runs_available else "N/A")
d3.metric("Dernière exécution", last_run_date if runs_available else "N/A")
d4.metric("Doublons détectés", duplicates_count if pg_available else "N/A")

st.divider()

# État des composants (PostgreSQL, Kafka, Airflow, Spark)
st.subheader("🔌 État des composants")


def format_status(is_ok: bool | None) -> str:
    if is_ok is None:
        return "Non sondé"
    return "🟢 Disponible" if is_ok else "🟠 À vérifier"


status_df = pd.DataFrame([
    {"Composant": "PostgreSQL", "Endpoint": pg_endpoint, "Statut": format_status(pg_available)},
    {"Composant": "Kafka", "Endpoint": f"{kafka_host}:{kafka_port}", "Statut": format_status(kafka_available)},
    {"Composant": "Airflow", "Endpoint": airflow_endpoint, "Statut": "Accès partiel" if airflow_available and not runs_available else format_status(airflow_available)},
    {"Composant": "Spark", "Endpoint": f"{spark_host}:{spark_port}" if spark_port else "Mode local", "Statut": format_status(spark_available)},
])

st.dataframe(status_df, use_container_width=True, hide_index=True)
