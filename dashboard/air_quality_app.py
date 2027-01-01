import os
from urllib.parse import quote_plus
import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()

st.set_page_config(
    page_title="Air Quality Dashboard",
    layout="wide"
)

db_url = os.getenv("DATABASE_URL")
if not db_url:
    user = os.getenv("POSTGRES_USER", "air_quality_user")
    password = quote_plus(os.getenv("POSTGRES_PASSWORD", "postgres"))
    host = os.getenv("POSTGRES_HOST", "127.0.0.1")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "air_quality")
    db_url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"

engine = create_engine(db_url)

st.title("🌍 Air Quality Monitoring")

# Chargement des données principales et des anomalies
MAX_ROWS = 20000
df = pd.read_sql(
    f"SELECT * FROM air_quality_measurements ORDER BY timestamp DESC LIMIT {MAX_ROWS}",
    engine
)
if len(df) == MAX_ROWS:
    st.caption(f"Affichage limité aux {MAX_ROWS} mesures les plus récentes.")

anomalies = pd.read_sql(
    "SELECT * FROM air_quality_anomalies ORDER BY timestamp DESC LIMIT 500",
    engine
)

# --- ÉTAPE 6.5 : FILTRES (Barre latérale) ---
st.sidebar.header("Filtres")

# 1. Filtre par capteur (sensor_id)
sensors = ["Tous"] + sorted(df["sensor_id"].dropna().unique().tolist()) if not df.empty else ["Tous"]
selected_sensor = st.sidebar.selectbox("Capteur (sensor_id)", sensors)

# 2. Filtre par date
if not df.empty:
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    min_date = df["timestamp"].min().date()
    max_date = df["timestamp"].max().date()
    date_range = st.sidebar.date_input("Plage de dates", value=(min_date, max_date))

# 3. Filtre par polluant
pollutant = st.sidebar.selectbox("Polluant à visualiser", ["pm2_5", "pm10", "no2", "o3"])

# 4. Filtre par statut (Normal vs Anomalie via is_anomaly)
status_filter = st.sidebar.selectbox("Statut de la mesure", ["Toutes", "Normal", "Anomalie"])

# Application des filtres sur df
filtered_df = df.copy()
if not filtered_df.empty:
    if selected_sensor != "Tous":
        filtered_df = filtered_df[filtered_df["sensor_id"] == selected_sensor]
    
    if isinstance(date_range, tuple) and len(date_range) == 2:
        start_d, end_d = date_range
        filtered_df = filtered_df[
            (filtered_df["timestamp"].dt.date >= start_d) &
            (filtered_df["timestamp"].dt.date <= end_d)
        ]

    if status_filter == "Normal":
        filtered_df = filtered_df[filtered_df["is_anomaly"] == False]
    elif status_filter == "Anomalie":
        filtered_df = filtered_df[filtered_df["is_anomaly"] == True]

# --- INDICATEURS CLÉS (KPI) ---
col1, col2, col3, col4 = st.columns(4)

col1.metric("Total measurements", len(filtered_df))
col2.metric(
    "Average PM2.5",
    round(filtered_df["pm2_5"].mean(), 2) if not filtered_df.empty else 0
)
col3.metric(
    "Average PM10",
    round(filtered_df["pm10"].mean(), 2) if not filtered_df.empty else 0
)
# Meme perimetre que le total : les mesures filtrees
col4.metric("Detected anomalies", int(filtered_df["is_anomaly"].sum()) if not filtered_df.empty else 0)

# --- ÉVOLUTION TEMPORELLE ---
if not filtered_df.empty:
    fig = px.line(
        filtered_df.sort_values("timestamp"),
        x="timestamp",
        y=pollutant,
        color="sensor_id",
        title=f"Evolution of {pollutant.upper()}"
    )
    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("Aucune mesure disponible pour les filtres sélectionnés.")

# --- ÉTAPE 6.4 : DÉTECTION D'ANOMALIES ---
st.subheader("🚨 Detected anomalies")
st.dataframe(anomalies, use_container_width=True)
