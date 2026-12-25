from __future__ import annotations

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine

st.set_page_config(
    page_title="Air Quality Data Catalog",
    page_icon="🌍",
    layout="wide",
)

st.title("Air Quality - Data Catalog")
st.sidebar.title("Navigation")

page = st.sidebar.radio(
    "Choisir une page",
    ["Datasets", "Métadonnées", "Data Lineage", "Data Quality"],
)

if st.sidebar.button("Rafraîchir les données"):
    st.cache_data.clear()
    st.rerun()


@st.cache_data(ttl=30)
def load_df(query: str, params: tuple[tuple[str, object], ...] = ()) -> pd.DataFrame:
    sql_params = dict(params)
    with engine.connect() as conn:
        return pd.read_sql(text(query), conn, params=sql_params)


try:
    if page == "Datasets":
        st.subheader("Datasets")
        df_datasets = load_df(
            """
            SELECT id, dataset_name, description, source, owner, created_at
            FROM catalog.datasets
            ORDER BY dataset_name ASC
            """
        )

        if df_datasets.empty:
            st.info("Aucun dataset trouvé dans catalog.datasets.")
        else:
            c1, c2 = st.columns(2)
            c1.metric("Datasets catalogués", len(df_datasets))
            c2.metric("Sources distinctes", df_datasets["source"].nunique(dropna=True))
            st.dataframe(df_datasets, use_container_width=True)

    elif page == "Métadonnées":
        st.subheader("Colonnes et métadonnées")
        df_cols = load_df(
            """
            SELECT
                d.dataset_name,
                c.column_name,
                c.data_type,
                c.nullable,
                c.description
            FROM catalog.columns c
            JOIN catalog.datasets d ON d.id = c.dataset_id
            ORDER BY d.dataset_name ASC, c.id ASC
            """
        )

        if df_cols.empty:
            st.info("Aucune colonne trouvée dans catalog.columns.")
        else:
            col_f1, col_f2 = st.columns(2)
            datasets = ["Tous"] + sorted(df_cols["dataset_name"].dropna().unique().tolist())
            selected_ds = col_f1.selectbox("Filtrer par dataset", datasets)
            search_col = col_f2.text_input("Rechercher une colonne").strip().lower()

            filtered = df_cols.copy()
            if selected_ds != "Tous":
                filtered = filtered[filtered["dataset_name"] == selected_ds]
            if search_col:
                filtered = filtered[
                    filtered["column_name"].str.lower().str.contains(search_col, na=False)
                ]

            st.metric("Colonnes affichées", len(filtered))
            st.dataframe(filtered, use_container_width=True)

    elif page == "Data Lineage":
        st.subheader("Traçabilité des données (Data Lineage)")

        df_lineage = load_df(
            """
            SELECT id, source_dataset, target_dataset, transformation, execution_date
            FROM catalog.lineage
            ORDER BY id ASC
            """
        )

        if df_lineage.empty:
            st.info("Aucune relation trouvée dans catalog.lineage.")
        else:
            col_f1, col_f2 = st.columns(2)
            sources = ["Tous"] + sorted(df_lineage["source_dataset"].dropna().unique().tolist())
            targets = ["Tous"] + sorted(df_lineage["target_dataset"].dropna().unique().tolist())

            selected_source = col_f1.selectbox("Filtrer par source", sources)
            selected_target = col_f2.selectbox("Filtrer par cible", targets)

            filtered = df_lineage.copy()
            if selected_source != "Tous":
                filtered = filtered[filtered["source_dataset"] == selected_source]
            if selected_target != "Tous":
                filtered = filtered[filtered["target_dataset"] == selected_target]

            lines = [
                "digraph lineage {",
                '  rankdir="LR";',
                '  node [shape=box, style="rounded,filled", fillcolor="#eef4ff", color="#2b5c8f", fontname="Arial"];',
                '  edge [color="#4a5568", fontname="Arial", fontsize=10];',
            ]
            for _, row in filtered.iterrows():
                src = str(row["source_dataset"]).replace('"', '\\"')
                dst = str(row["target_dataset"]).replace('"', '\\"')
                label = str(row["transformation"] or "").replace('"', '\\"')
                lines.append(f'  "{src}" -> "{dst}" [label="{label}"];')
            lines.append("}")

            st.markdown("#### Graphe de lignage")
            try:
                st.graphviz_chart("\n".join(lines), use_container_width=True)
            except Exception:
                st.warning(
                    "Rendu Graphviz indisponible sur cet environnement ; affichage tabulaire conservé."
                )

            st.markdown("#### Détail des transformations (`catalog.lineage`)")
            st.dataframe(filtered, use_container_width=True)

    elif page == "Data Quality":
        st.subheader("Métriques de qualité")
        df_quality = load_df(
            """
            SELECT
                d.dataset_name,
                q.total_rows,
                q.missing_values,
                q.duplicate_rows,
                q.completeness,
                q.freshness,
                q.measured_at
            FROM catalog.quality_metrics q
            JOIN catalog.datasets d ON d.id = q.dataset_id
            ORDER BY q.measured_at DESC, q.id DESC
            """
        )

        if df_quality.empty:
            st.info("Aucune métrique trouvée dans catalog.quality_metrics.")
        else:
            latest = df_quality.drop_duplicates(subset=["dataset_name"], keep="first")
            c1, c2, c3 = st.columns(3)
            c1.metric("Lignes totales (dernière mesure)", int(latest["total_rows"].sum()))
            c2.metric("Valeurs manquantes", int(latest["missing_values"].sum()))
            avg_comp = float(latest["completeness"].mean()) * 100
            c3.metric("Complétude moyenne", f"{avg_comp:.2f} %")

            display_df = df_quality.copy()
            display_df["completeness_pct"] = (display_df["completeness"] * 100).round(2)
            st.dataframe(display_df, use_container_width=True)

except Exception as exc:
    st.error(f"Erreur de connexion ou de requête PostgreSQL : {exc}")