from __future__ import annotations

import os
import socket
from urllib.parse import quote_plus

import pandas as pd
import requests
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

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
        user = os.getenv("POSTGRES_USER", "air_quality_user")
        password = quote_plus(os.getenv("POSTGRES_PASSWORD", "postgres"))
        host = os.getenv("POSTGRES_HOST", "127.0.0.1")
        port = os.getenv("POSTGRES_PORT", "5432")
        db = os.getenv("POSTGRES_DB", "air_quality")
        url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"
    return create_engine(url, pool_pre_ping=True)


def check_tcp(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


# ---------------------------------------------------------
# 1. COLLECTE RÉELLE : POSTGRESQL & DATA QUALITY
# ---------------------------------------------------------
pg_available = False
messages_processed = 0
completeness_pct = 0.0
duplicates_count = 0

try:
    engine = build_engine()
    with engine.connect() as conn:
        pg_available = True
        df_quality = pd.read_sql(
            text("""
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT (sensor_id, timestamp)) AS distinct_rows,
                    COUNT(pm2_5) AS non_null_pm25,
                    COUNT(pm10) AS non_null_pm10,
                    COUNT(no2) AS non_null_no2,
                    COUNT(o3) AS non_null_o3
                FROM public.air_quality_measurements
            """),
            conn,
        )
        row = df_quality.iloc[0]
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
except Exception as e:
    st.sidebar.warning(f"PostgreSQL inaccessible : {e}")

# ---------------------------------------------------------
# 2. COLLECTE RÉELLE : AIRFLOW (API REST)
# ---------------------------------------------------------
airflow_url = os.getenv("AIRFLOW_API_URL", "http://127.0.0.1:8080/api/v1")
airflow_user = os.getenv("AIRFLOW_USER", "airflow")
airflow_pass = os.getenv("AIRFLOW_PASSWORD", "airflow")

airflow_available = False
dags_count = 0
dag_success = 0
dag_failed = 0
last_run_date = "N/A"
avg_duration_sec = 0.0

try:
    resp_dags = requests.get(
        f"{airflow_url}/dags",
        auth=(airflow_user, airflow_pass),
        timeout=2,
    )
    if resp_dags.status_code == 200:
        airflow_available = True
        dags = resp_dags.json().get("dags", [])
        dags_count = len(dags)

        resp_runs = requests.get(
            f"{airflow_url}/dags/~/dagRuns?limit=100",
            auth=(airflow_user, airflow_pass),
            timeout=2,
        )
        if resp_runs.status_code == 200:
            runs = resp_runs.json().get("dag_runs", [])
            dag_success = sum(1 for r in runs if r.get("state") == "success")
            dag_failed = sum(1 for r in runs if r.get("state") == "failed")
            if runs:
                last_run_date = runs[-1].get("execution_date", "N/A")[:19]
                durations = []
                for r in runs:
                    if r.get("start_date") and r.get("end_date"):
                        dt = pd.to_datetime(r["end_date"]) - pd.to_datetime(r["start_date"])
                        durations.append(dt.total_seconds())
                if durations:
                    avg_duration_sec = round(sum(durations) / len(durations), 2)
except Exception:
    airflow_available = False

# ---------------------------------------------------------
# 3. VÉRIFICATION DISPONIBILITÉ KAFKA & SPARK
# ---------------------------------------------------------
kafka_host = os.getenv("KAFKA_HOST", "127.0.0.1")
kafka_port = int(os.getenv("KAFKA_PORT", "9092"))
kafka_available = check_tcp(kafka_host, kafka_port)

spark_host = os.getenv("SPARK_HOST", "127.0.0.1")
spark_port = int(os.getenv("SPARK_PORT", "8081"))
spark_available = check_tcp(spark_host, spark_port)

# ---------------------------------------------------------
# AFFICHAGE PRINCIPAL (Structure visuelle Étape 8.4)
# ---------------------------------------------------------
col1, col2 = st.columns(2)
col1.metric("Pipelines réussis (Airflow)", dag_success if airflow_available else "N/A")
col2.metric("Pipelines échoués (Airflow)", dag_failed if airflow_available else "N/A")

col3, col4 = st.columns(2)
col3.metric("Messages traités (PostgreSQL)", f"{messages_processed:,}".replace(",", " "))
col4.metric("Complétude des données", f"{completeness_pct}%" if pg_available else "N/A")

st.divider()

# Détails Airflow & Data Quality (Étapes 8.1 & 8.2)
st.subheader("📊 Métriques détaillées des traitements")
d1, d2, d3, d4 = st.columns(4)
d1.metric("DAGs déclarés", dags_count if airflow_available else "N/A")
d2.metric("Durée moyenne DAG (s)", avg_duration_sec if airflow_available else "N/A")
d3.metric("Dernière exécution", last_run_date)
d4.metric("Doublons détectés", duplicates_count if pg_available else "N/A")

st.divider()

# État des composants (PostgreSQL, Kafka, Airflow, Spark)
st.subheader("🔌 État des composants")


def format_status(is_ok: bool) -> str:
    return "🟢 Disponible" if is_ok else "🟠 À vérifier (hors ligne)"


status_df = pd.DataFrame([
    {"Composant": "PostgreSQL", "Endpoint": f"{os.getenv('POSTGRES_HOST', '127.0.0.1')}:5432", "Statut": format_status(pg_available)},
    {"Composant": "Kafka", "Endpoint": f"{kafka_host}:{kafka_port}", "Statut": format_status(kafka_available)},
    {"Composant": "Airflow", "Endpoint": airflow_url, "Statut": format_status(airflow_available)},
    {"Composant": "Spark", "Endpoint": f"{spark_host}:{spark_port}", "Statut": format_status(spark_available)},
])

st.dataframe(status_df, use_container_width=True, hide_index=True)
