"""KAN-15 — Persistance transactionnelle des mesures traitées dans PostgreSQL."""

import json
import os
from pathlib import Path
from time import perf_counter

import psycopg
from pyspark.sql import DataFrame


SCHEMA_PATH = Path(__file__).resolve().parents[2] / "infrastructure/postgres/init/01_etl.sql"

UPSERT_MEASUREMENT = """
    INSERT INTO public.air_quality_measurements (
        event_id, sensor_id, timestamp, lat, lon, pm2_5, pm10, no2, o3,
        temperature, humidity, status, is_anomaly, anomaly_reasons,
        source_topic, source_partition, source_offset, kafka_timestamp
    ) VALUES (
        %(event_id)s, %(sensor_id)s, %(timestamp)s, %(lat)s, %(lon)s,
        %(pm2_5)s, %(pm10)s, %(no2)s, %(o3)s, %(temperature)s, %(humidity)s,
        %(status)s, %(is_anomaly)s, %(anomaly_reasons)s,
        %(source_topic)s, %(source_partition)s, %(source_offset)s, %(kafka_timestamp)s
    ) ON CONFLICT (event_id) DO UPDATE SET
        sensor_id = EXCLUDED.sensor_id, timestamp = EXCLUDED.timestamp,
        lat = EXCLUDED.lat, lon = EXCLUDED.lon, pm2_5 = EXCLUDED.pm2_5,
        pm10 = EXCLUDED.pm10, no2 = EXCLUDED.no2, o3 = EXCLUDED.o3,
        temperature = EXCLUDED.temperature, humidity = EXCLUDED.humidity,
        status = EXCLUDED.status, is_anomaly = EXCLUDED.is_anomaly,
        anomaly_reasons = EXCLUDED.anomaly_reasons, kafka_timestamp = EXCLUDED.kafka_timestamp
"""

UPSERT_ANOMALY = """
    INSERT INTO public.air_quality_anomalies (
        event_id, sensor_id, timestamp, pm2_5, pm10, no2, o3, anomaly_reasons
    ) VALUES (
        %(event_id)s, %(sensor_id)s, %(timestamp)s, %(pm2_5)s,
        %(pm10)s, %(no2)s, %(o3)s, %(anomaly_reasons)s
    ) ON CONFLICT (event_id) DO UPDATE SET
        sensor_id = EXCLUDED.sensor_id, timestamp = EXCLUDED.timestamp,
        pm2_5 = EXCLUDED.pm2_5, pm10 = EXCLUDED.pm10, no2 = EXCLUDED.no2,
        o3 = EXCLUDED.o3, anomaly_reasons = EXCLUDED.anomaly_reasons
"""


def connect():
    """Utiliser la configuration PostgreSQL locale ou celle du réseau Docker."""
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "air_quality"),
        user=os.getenv("POSTGRES_USER", "air_quality_user"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=10,
    )


def initialize_schema() -> None:
    """Créer les tables sur une base neuve ou un volume déjà initialisé."""
    with connect() as conn:
        conn.execute(SCHEMA_PATH.read_text(encoding="utf-8"))


def decode_processed(key: str, payload: str) -> dict:
    """Vérifier l'identité et la cohérence du message publié par le pipeline."""
    event = json.loads(payload)
    expected_id = f"{event['source_topic']}:{event['source_partition']}:{event['source_offset']}"
    if event["event_id"] != expected_id or key != event["sensor_id"]:
        raise ValueError("Identifiant ou clé Kafka incohérents dans processed_data")
    reasons = event["anomaly_reasons"]
    if not isinstance(reasons, list) or type(event["is_anomaly"]) is not bool or event["is_anomaly"] != bool(reasons):
        raise ValueError("Classification d'anomalie incohérente dans processed_data")
    return event


def store_batch(batch: DataFrame, batch_id: int) -> None:
    """Enregistrer le micro-lot dans une transaction, puis laisser Spark valider ses offsets."""
    started = perf_counter()
    count = 0
    anomalies = 0
    with connect() as conn:
        with conn.cursor() as cursor:
            for row in batch.select("kafka_key", "raw_payload").toLocalIterator():
                event = decode_processed(row.kafka_key, row.raw_payload)
                cursor.execute(UPSERT_MEASUREMENT, event)
                if event["is_anomaly"]:
                    cursor.execute(UPSERT_ANOMALY, event)
                    anomalies += 1
                else:
                    cursor.execute("DELETE FROM public.air_quality_anomalies WHERE event_id = %s",
                                   (event["event_id"],))
                count += 1
    elapsed = perf_counter() - started
    print(f"Micro-lot PostgreSQL {batch_id}: {count} mesures, {anomalies} anomalies, {elapsed:.3f} s", flush=True)
