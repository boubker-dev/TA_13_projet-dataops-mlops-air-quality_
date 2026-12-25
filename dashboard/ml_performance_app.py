import os
import pandas as pd
import plotly.express as px
import streamlit as st
import mlflow
from mlflow.tracking import MlflowClient

st.set_page_config(
    page_title="MLflow Performance Dashboard",
    page_icon="🤖",
    layout="wide",
)

st.title("🤖 Suivi des Performances MLflow (KAN-34)")

# Configuration de l'URI MLflow (par défaut local ou serveur Docker MLflow)
tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
mlflow.set_tracking_uri(tracking_uri)

try:
    client = MlflowClient(tracking_uri=tracking_uri)
    experiments = client.search_experiments()
except Exception as e:
    st.error(f"Impossible de se connecter au serveur MLflow ({tracking_uri}) : {e}")
    st.stop()

# Récupération de tous les runs et modèles enregistrés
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
            "model_name": params.get("model_name", tags.get("mlflow.runName", "Modèle inconnu")),
            "model_version": params.get("model_version", tags.get("model_version", "N/A")),
            "start_time": pd.to_datetime(run.info.start_time, unit="ms"),
            "accuracy": metrics.get("accuracy"),
            "precision": metrics.get("precision"),
            "recall": metrics.get("recall"),
            "f1_score": metrics.get("f1_score"),
            "training_time": metrics.get("training_time"),
        })

df_runs = pd.DataFrame(runs_data)

# Récupération des modèles enregistrés dans le Model Registry (Production / Staging)
registered_models = []
try:
    for rm in client.search_registered_models():
        for mv in rm.latest_versions:
            registered_models.append({
                "Modèle": rm.name,
                "Version": mv.version,
                "Statut / Stage": mv.current_stage,
                "Run ID": mv.run_id,
            })
except Exception:
    pass

df_registry = pd.DataFrame(registered_models)

# ---------------------------------------------------------
# 1, 2, 3 : INDICATEURS CLÉS (KPI)
# ---------------------------------------------------------
col1, col2, col3, col4 = st.columns(4)

# 1. Nombre d'expériences
col1.metric("1. Nombre d'expériences", len(experiments))

# 2. Nombre de modèles entraînés (runs)
col2.metric("2. Modèles entraînés (runs)", len(df_runs))

# 3. Meilleur F1-score
if not df_runs.empty and "f1_score" in df_runs.columns and df_runs["f1_score"].notna().any():
    best_f1 = round(df_runs["f1_score"].max(), 4)
else:
    best_f1 = "N/A"
col3.metric("3. Meilleur F1-score", best_f1)

# 7. Statut du modèle en production (résumé rapide)
prod_count = len(df_registry[df_registry["Statut / Stage"] == "Production"]) if not df_registry.empty else 0
col4.metric("7. Modèles en Production", prod_count)

st.divider()

if df_runs.empty:
    st.info(
        "Aucune exécution (run) MLflow détectée pour le moment. "
        "Dès qu'un script d'entraînement enregistrera ses métriques dans MLflow, "
        "les comparaisons et courbes s'afficheront automatiquement ici."
    )
else:
    # ---------------------------------------------------------
    # 4. COMPARAISON DES MODÈLES
    # ---------------------------------------------------------
    st.subheader("4. Comparaison des modèles")
    metric_cols = [c for c in ["accuracy", "precision", "recall", "f1_score"] if c in df_runs.columns]
    if metric_cols:
        df_melted = df_runs.melt(
            id_vars=["run_name", "model_name"],
            value_vars=metric_cols,
            var_name="Métrique",
            value_name="Score",
        ).dropna(subset=["Score"])

        if not df_melted.empty:
            fig_comp = px.bar(
                df_melted,
                x="run_name",
                y="Score",
                color="Métrique",
                barmode="group",
                title="Comparaison des performances par run",
            )
            st.plotly_chart(fig_comp, use_container_width=True)

    st.dataframe(df_runs, use_container_width=True)

    # ---------------------------------------------------------
    # 5. ÉVOLUTION DES PERFORMANCES
    # ---------------------------------------------------------
    st.subheader("5. Évolution des performances dans le temps")
    if "f1_score" in df_runs.columns and df_runs["f1_score"].notna().any():
        fig_evol = px.line(
            df_runs.sort_values("start_time"),
            x="start_time",
            y="f1_score",
            color="experiment",
            markers=True,
            title="Évolution du F1-score au fil des entraînements",
        )
        st.plotly_chart(fig_evol, use_container_width=True)

# ---------------------------------------------------------
# 6 & 7 : HISTORIQUE DES VERSIONS & STATUT EN PRODUCTION
# ---------------------------------------------------------
st.subheader("6 & 7. Historique des versions et statut en production")
if not df_registry.empty:
    st.dataframe(df_registry, use_container_width=True)
else:
    st.info("Aucun modèle n'est encore enregistré dans le MLflow Model Registry (statut Production/Staging).")
