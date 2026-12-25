from __future__ import annotations

import os
from urllib.parse import quote_plus

import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()


def build_engine():
    url = os.getenv("DATABASE_URL")
    if not url:
        user = os.getenv("POSTGRES_USER", "air_quality_user")
        password = quote_plus(os.getenv("POSTGRES_PASSWORD", ""))
        host = os.getenv("POSTGRES_HOST", "127.0.0.1")
        port = os.getenv("POSTGRES_PORT", "5432")
        db = os.getenv("POSTGRES_DB", "air_quality")
        url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"
    return create_engine(url, pool_pre_ping=True)


engine = build_engine()

st.set_page_config(page_title="Air Quality Monitoring", page_icon="🌬️", layout="wide")
st.title("Air Quality — Surveillance & Anomalies")

if st.sidebar.button("Rafraîchir"):
    st.cache_data.clear()
    st.rerun()


@st.cache_data(ttl=30)
def load_df(query: str) -> pd.DataFrame:
    with engine.connect() as conn:
        return pd.read_sql(text(query), conn)


try:
    kpi_df = load_df(
        """
        SELECT
            COUNT(*) AS total_measurements,
            COUNT(DISTINCT sensor_id) AS active_sensors,
            AVG(pm2_5) AS avg_pm25,
            AVG(pm10) AS avg_pm10,
            AVG(no2) AS avg_no2,
            AVG(o3) AS avg_o3
        FROM public.air_quality_measurements
        """
    )
    anom_df = load_df("SELECT COUNT(*) AS total_anomalies FROM public.air_quality_anomalies")

    kpi = kpi_df.iloc[0]
    total_anomalies = int(anom_df.iloc[0]["total_anomalies"]) if not anom_df.empty else 0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total mesures", int(kpi["total_measurements"] or 0))
    c2.metric("Capteurs actifs", int(kpi["active_sensors"] or 0))
    c3.metric("Anomalies", total_anomalies)
    c4.metric("Moyenne PM2.5", f"{float(kpi['avg_pm25'] or 0):.2f}")

    p1, p2, p3 = st.columns(3)
    p1.metric("Moyenne PM10", f"{float(kpi['avg_pm10'] or 0):.2f}")
    p2.metric("Moyenne NO2", f"{float(kpi['avg_no2'] or 0):.2f}")
    p3.metric("Moyenne O3", f"{float(kpi['avg_o3'] or 0):.2f}")

    ts_df = load_df(
        """
        SELECT
            date_trunc('hour', timestamp) AS bucket_hour,
            AVG(pm2_5) AS pm2_5,
            AVG(pm10) AS pm10,
            AVG(no2) AS no2,
            AVG(o3) AS o3
        FROM public.air_quality_measurements
        GROUP BY 1
        ORDER BY 1 ASC
        """
    )

    st.subheader("Évolution des polluants dans le temps")
    if ts_df.empty:
        st.info("Aucune mesure temporelle disponible.")
    else:
        chart_df = ts_df.set_index("bucket_hour")[["pm2_5", "pm10", "no2", "o3"]]
        st.line_chart(chart_df, use_container_width=True)

    st.subheader("Dernières anomalies détectées")
    recent_anom = load_df(
        """
        SELECT *
        FROM public.air_quality_anomalies
        ORDER BY timestamp DESC NULLS LAST
        LIMIT 50
        """
    )
    if recent_anom.empty:
        st.info("Aucune anomalie enregistrée pour l'instant.")
    else:
        st.dataframe(recent_anom, use_container_width=True)

except Exception as exc:
    st.error(f"Erreur PostgreSQL : {exc}")