from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import text

# Permet d'importer dataops/catalog/metadata_collector.py quel que soit le cwd du worker
PROJECT_ROOT = Path(os.getenv("AIR_QUALITY_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dataops.catalog.lineage_builder import get_lineage_edges  # noqa: E402
from dataops.catalog.metadata_collector import (  # noqa: E402
    TABLE_CONFIG,
    build_engine,
    compute_quality_metrics,
    list_columns,
    list_tables,
)


def discover_datasets(**context) -> list[dict[str, str]]:
    engine = build_engine()
    tables = list_tables(engine)
    discovered = [{"schema": schema, "table": table} for schema, table in tables]
    context["ti"].xcom_push(key="datasets", value=discovered)
    return discovered


def collect_metadata(**context) -> dict[str, list[dict]]:
    engine = build_engine()
    datasets = context["ti"].xcom_pull(task_ids="discover_datasets", key="datasets") or []

    metadata_by_table: dict[str, list[dict]] = {}
    for item in datasets:
        schema = item["schema"]
        table = item["table"]
        cols = list_columns(engine, schema, table)
        metadata_by_table[f"{schema}.{table}"] = [
            {
                "column_name": col_name,
                "data_type": data_type,
                "nullable": nullable,
            }
            for col_name, data_type, nullable in cols
        ]

    context["ti"].xcom_push(key="metadata_by_table", value=metadata_by_table)
    return metadata_by_table


def calculate_quality(**context) -> dict[str, dict]:
    engine = build_engine()
    datasets = context["ti"].xcom_pull(task_ids="discover_datasets", key="datasets") or []

    quality_by_table: dict[str, dict] = {}
    for item in datasets:
        schema = item["schema"]
        table = item["table"]
        metrics = compute_quality_metrics(engine, schema, table)
        freshness = metrics.get("freshness")
        quality_by_table[f"{schema}.{table}"] = {
            "total_rows": metrics["total_rows"],
            "missing_values": metrics["missing_values"],
            "duplicate_rows": metrics["duplicate_rows"],
            "completeness": metrics["completeness"],
            "freshness": freshness.isoformat() if freshness is not None else None,
        }

    context["ti"].xcom_push(key="quality_by_table", value=quality_by_table)
    return quality_by_table


def extract_lineage(**context) -> list[dict[str, str]]:
    edges = get_lineage_edges()
    context["ti"].xcom_push(key="lineage_edges", value=edges)
    return edges


def update_catalog(**context) -> None:
    ti = context["ti"]
    datasets = ti.xcom_pull(task_ids="discover_datasets", key="datasets") or []
    metadata_by_table = ti.xcom_pull(task_ids="collect_metadata", key="metadata_by_table") or {}
    quality_by_table = ti.xcom_pull(task_ids="calculate_quality", key="quality_by_table") or {}
    lineage_edges = ti.xcom_pull(task_ids="extract_lineage", key="lineage_edges") or []

    if {(item["schema"], item["table"]) for item in datasets} != set(TABLE_CONFIG) or not lineage_edges:
        raise ValueError("Collecte incomplète, jeux de données ou traçabilité absents.")
    for item in datasets:
        key = f"{item['schema']}.{item['table']}"
        if not metadata_by_table.get(key) or not quality_by_table.get(key):
            raise ValueError(f"Métadonnées ou métriques absentes pour {key}.")

    engine = build_engine()
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    with engine.begin() as conn:
        for item in datasets:
            schema = item["schema"]
            table = item["table"]
            key = f"{schema}.{table}"
            cfg = TABLE_CONFIG[(schema, table)]

            dataset_id = conn.execute(
                text(
                    """
                    INSERT INTO catalog.datasets (dataset_name, description, source, owner)
                    VALUES (:name, :description, :source, :owner)
                    ON CONFLICT (dataset_name) DO UPDATE
                        SET description = EXCLUDED.description,
                            source = EXCLUDED.source
                    RETURNING id
                    """
                ),
                {
                    "name": table,
                    "description": cfg["description"],
                    "source": cfg["source"],
                    "owner": "Data Engineering",
                },
            ).scalar_one()

            cols = metadata_by_table.get(key, [])
            conn.execute(
                text("DELETE FROM catalog.columns WHERE dataset_id = :dataset_id"),
                {"dataset_id": dataset_id},
            )
            for col in cols:
                conn.execute(
                    text(
                        """
                        INSERT INTO catalog.columns (dataset_id, column_name, data_type, description, nullable)
                        VALUES (:dataset_id, :col_name, :data_type, :description, :nullable)
                        """
                    ),
                    {
                        "dataset_id": dataset_id,
                        "col_name": col["column_name"],
                        "data_type": col["data_type"],
                        "description": f"Colonne {schema}.{table}.{col['column_name']}",
                        "nullable": col["nullable"],
                    },
                )

            metrics = quality_by_table.get(key)
            if metrics:
                freshness_raw = metrics.get("freshness")
                freshness = datetime.fromisoformat(freshness_raw) if freshness_raw else None
                conn.execute(
                    text(
                        """
                        INSERT INTO catalog.quality_metrics (
                            dataset_id, total_rows, missing_values, duplicate_rows,
                            completeness, freshness, measured_at
                        )
                        VALUES (
                            :dataset_id, :total_rows, :missing_values, :duplicate_rows,
                            :completeness, :freshness, :measured_at
                        )
                        """
                    ),
                    {
                        "dataset_id": dataset_id,
                        "total_rows": metrics["total_rows"],
                        "missing_values": metrics["missing_values"],
                        "duplicate_rows": metrics["duplicate_rows"],
                        "completeness": metrics["completeness"],
                        "freshness": freshness,
                        "measured_at": now,
                    },
                )

        for edge in lineage_edges:
            exists = conn.execute(
                text(
                    """
                    SELECT 1 FROM catalog.lineage
                    WHERE source_dataset = :src
                      AND target_dataset = :dst
                      AND transformation = :tr
                    LIMIT 1
                    """
                ),
                {
                    "src": edge["source_dataset"],
                    "dst": edge["target_dataset"],
                    "tr": edge["transformation"],
                },
            ).scalar()

            if not exists:
                conn.execute(
                    text(
                        """
                        INSERT INTO catalog.lineage (source_dataset, target_dataset, transformation, execution_date)
                        VALUES (:src, :dst, :tr, :exec_date)
                        """
                    ),
                    {
                        "src": edge["source_dataset"],
                        "dst": edge["target_dataset"],
                        "tr": edge["transformation"],
                        "exec_date": now,
                    },
                )


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="catalog_metadata_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["data-catalog", "air-quality", "kan-31"],
) as dag:
    t_discover = PythonOperator(
        task_id="discover_datasets",
        python_callable=discover_datasets,
    )
    t_metadata = PythonOperator(
        task_id="collect_metadata",
        python_callable=collect_metadata,
    )
    t_quality = PythonOperator(
        task_id="calculate_quality",
        python_callable=calculate_quality,
    )
    t_lineage = PythonOperator(
        task_id="extract_lineage",
        python_callable=extract_lineage,
    )
    t_update = PythonOperator(
        task_id="update_catalog",
        python_callable=update_catalog,
    )

    t_discover >> [t_metadata, t_quality] >> t_lineage >> t_update
