"""Tests unitaires pour les sensors Airflow (KAN-19)."""

import ast
from pathlib import Path

SENSORS_PATH = Path(__file__).resolve().parents[1] / "airflow" / "plugins" / "air_quality_sensors.py"
DAG_PATH = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "air_quality_daily_dag.py"


def test_sensor_classes_defined():
    assert SENSORS_PATH.exists(), f"Fichier sensors introuvable : {SENSORS_PATH}"
    tree = ast.parse(SENSORS_PATH.read_text(encoding="utf-8"))
    class_names = {node.name for node in ast.walk(tree) if isinstance(node, ast.ClassDef)}
    assert "AirQualityDataAvailabilitySensor" in class_names
    assert "StreamingCompletionSensor" in class_names


def test_daily_dag_uses_sensors_with_timeout():
    source = DAG_PATH.read_text(encoding="utf-8")
    assert "wait_for_new_data" in source
    assert "wait_for_streaming_completion" in source
    assert "timeout=600" in source
    assert "poke_interval=30" in source
    assert 'mode="reschedule"' in source
