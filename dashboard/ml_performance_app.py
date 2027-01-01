import os
import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
import mlflow
from mlflow.tracking import MlflowClient

load_dotenv()

st.set_page_config(
    page_title="MLflow Performance Dashboard",
    page_icon="🤖",
    layout="wide",
)

st.title("🤖 Suivi des Performances MLflow (KAN-34)")

# Configuration de l'URI MLflow (par défaut serveur Docker http://localhost:5000 ou base locale sqlite)
tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
mlflow.set_tracking_uri(tracking_uri)

try:
    client = MlflowClient(tracking_uri=tracking_uri)
    experiments = client.search_experiments()
except Exception as e:
    st.error(f"Impossible de se connecter au serveur MLflow ({tracking_uri}) : {e}")
    st.stop()

# Récupération de tous les runs (Régression PM2.5 + Classification Anomalies)
runs_data = []
for exp in experiments:
    runs = client.search_runs(experiment_ids=[exp.experiment_id])
    for run in runs:
        metrics = run.data.metrics
        params = run.data.params
        tags = run.data.tags
        runs_data.append({
            "experiment": exp.name,
            "run_id": run.info.run_id,
            "run_name": run.info.run_name or run.info.run_id[:8],
            "model_name": params.get("model_name", tags.get("mlflow.runName", "Modèle")),
            "model_version": params.get("model_version", tags.get("model_version", "N/A")),
            "start_time": pd.to_datetime(run.info.start_time, unit="ms"),
            # Métriques Régression (Champion air_quality_pm25_forecaster)
            "mae": metrics.get("mae", metrics.get("test_mae")),
            "rmse": metrics.get("rmse", metrics.get("test_rmse")),
            "r2": metrics.get("r2", metrics.get("test_r2")),
            # Métriques Classification (Détection d'anomalies)
            "accuracy": metrics.get("accuracy", metrics.get("test_accuracy")),
            "precision": metrics.get("precision", metrics.get("test_precision")),
            "recall": metrics.get("recall", metrics.get("test_recall")),
            "f1_score": metrics.get("f1_score", metrics.get("test_f1")),
            "pr_auc": metrics.get("pr_auc", metrics.get("test_pr_auc")),
            "training_time": metrics.get("training_time"),
        })

df_runs = pd.DataFrame(runs_data)

# Récupération des modèles enregistrés dans le Model Registry (ex. air_quality_pm25_forecaster)
registered_models = []
try:
    for rm in client.search_registered_models():
        aliases = getattr(rm, "aliases", {}) or {}
        alias_by_version = {str(v): k for k, v in aliases.items()}
        # latest_versions omet le champion des qu'une version plus recente existe
        for mv in client.search_model_versions(f"name='{rm.name}'"):
            version_str = str(mv.version)
            registered_models.append({
                "Modèle": rm.name,
                "Version": version_str,
                "Alias": alias_by_version.get(version_str, "—"),
                "Statut / Stage": mv.current_stage or "Active",
                "Run ID": mv.run_id,
            })
except Exception:
    pass

df_registry = pd.DataFrame(registered_models)

# ---------------------------------------------------------
# 1, 2, 3, 7 : INDICATEURS CLÉS (KPI)
# ---------------------------------------------------------
col1, col2, col3, col4, col5 = st.columns(5)

col1.metric("1. Expériences", len(experiments))
col2.metric("2. Runs entraînés", len(df_runs))

# Meilleur MAE (Régression PM2.5 — plus bas = meilleur)
if not df_runs.empty and "mae" in df_runs.columns and df_runs["mae"].notna().any():
    best_mae = f"{df_runs['mae'].min():.2f} µg/m³"
else:
    best_mae = "N/A"
col3.metric("3a. Meilleur MAE (PM2.5)", best_mae)

# Meilleur R² ou F1-score
if not df_runs.empty and "r2" in df_runs.columns and df_runs["r2"].notna().any():
    best_r2 = f"{df_runs['r2'].max():.3f}"
else:
    best_r2 = "N/A"
col4.metric("3b. Meilleur R² (PM2.5)", best_r2)

# Statut Champion / Production
champion_count = 0
if not df_registry.empty:
    champion_count = len(
        df_registry[
            (df_registry["Alias"] == "champion") | (df_registry["Statut / Stage"] == "Production")
        ]
    )
col5.metric("7. Modèles Champion / Prod", champion_count)

st.divider()

if df_runs.empty:
    st.info(
        "Aucune exécution (run) MLflow détectée sur cette URI. "
        "Assurez-vous que le serveur MLflow (`http://localhost:5000`) est démarré."
    )
else:
    # ---------------------------------------------------------
    # 4. COMPARAISON DES MODÈLES (Régression vs Classification)
    # ---------------------------------------------------------
    st.subheader("4. Comparaison des modèles")
    task_choice = st.radio(
        "Famille de métriques à comparer :",
        ["Prévision PM2.5 (MAE, RMSE, R²)", "Détection d'anomalies (Accuracy, Precision, Recall, F1)"],
        horizontal=True,
    )

    if task_choice.startswith("Prévision"):
        selected_metrics = [c for c in ["mae", "rmse", "r2"] if c in df_runs.columns]
    else:
        selected_metrics = [c for c in ["accuracy", "precision", "recall", "f1_score"] if c in df_runs.columns]

    df_melted = df_runs.melt(
        id_vars=["run_name", "model_name"],
        value_vars=selected_metrics,
        var_name="Métrique",
        value_name="Score",
    ).dropna(subset=["Score"])

    if not df_melted.empty:
        fig_comp = px.bar(
            df_melted.head(60),
            x="run_name",
            y="Score",
            color="Métrique",
            barmode="group",
            title=f"Comparaison des performances — {task_choice}",
        )
        st.plotly_chart(fig_comp, use_container_width=True)
    else:
        st.info(f"Aucun run enregistré pour la catégorie : {task_choice}.")

    st.dataframe(df_runs, use_container_width=True)

    # ---------------------------------------------------------
    # 5. ÉVOLUTION DES PERFORMANCES DANS LE TEMPS
    # ---------------------------------------------------------
    st.subheader("5. Évolution des performances dans le temps")
    if "mae" in df_runs.columns and df_runs["mae"].notna().any():
        fig_evol = px.line(
            df_runs.dropna(subset=["mae"]).sort_values("start_time"),
            x="start_time",
            y="mae",
            color="experiment",
            markers=True,
            title="Évolution du MAE (µg/m³) au fil des entraînements",
        )
        st.plotly_chart(fig_evol, use_container_width=True)

# ---------------------------------------------------------
# 6 & 7 : HISTORIQUE DES VERSIONS & STATUT DU CHAMPION
# ---------------------------------------------------------
st.subheader("6 & 7. Historique des versions et statut du modèle champion")
if not df_registry.empty:
    st.dataframe(df_registry, use_container_width=True)
else:
    st.info("Aucun modèle enregistré dans le MLflow Model Registry (ex. air_quality_pm25_forecaster).")
