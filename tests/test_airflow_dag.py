"""Tests unitaires pour le DAG quotidien Airflow (KAN-18)."""

import ast
from pathlib import Path

DAG_PATH = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "air_quality_daily_dag.py"


def test_dag_file_exists_and_parses():
    assert DAG_PATH.exists(), f"Fichier DAG introuvable : {DAG_PATH}"
    source = DAG_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    func_names = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
    expected = {
        "check_postgres_connection",
        "extract_daily_data",
        "validate_data_quality",
        "train_anomaly_model",
        "evaluate_model",
        "compare_with_production",
        "promote_model",
        "skip_promotion",
        "pipeline_summary",
    }
    assert expected.issubset(func_names), f"Fonctions manquantes : {expected - func_names}"
