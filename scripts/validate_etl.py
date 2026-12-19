"""KAN-16 — Comparer les événements Kafka et les lignes PostgreSQL de la recette ETL."""

from datetime import datetime
import json
import os
import time
import uuid

from confluent_kafka import Consumer, TopicPartition
from dotenv import load_dotenv
from psycopg.rows import dict_row

from dataops.iot.simulator import validate_event
from dataops.iot.topics import config
from dataops.streaming.consumer import ANOMALY_THRESHOLDS
from dataops.streaming.storage import connect


def read_topic(consumer: Consumer, topic: str) -> list:
    """Relire un instantané des topics de recette sans modifier les offsets des applications."""
    metadata = consumer.list_topics(topic, timeout=10).topics[topic]
    if metadata.error:
        raise RuntimeError(metadata.error)
    starts = []
    ends = {}
    expected_count = 0
    for partition in sorted(metadata.partitions):
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
        starts.append(TopicPartition(topic, partition, low))
        ends[partition] = high
        expected_count += high - low

    consumer.assign(starts)
    messages = []
    deadline = time.monotonic() + 60
    while len(messages) < expected_count and time.monotonic() < deadline:
        message = consumer.poll(0.5)
        if message is None:
            continue
        if message.error():
            raise RuntimeError(message.error())
        if message.offset() < ends[message.partition()]:
            messages.append(message)
    if len(messages) != expected_count:
        raise RuntimeError(f"Lecture incomplète de {topic}: {len(messages)}/{expected_count}")
    return messages


def require(condition, description: str) -> None:
    if not condition:
        raise RuntimeError(description)


def expected_events(messages: list) -> dict:
    expected = {}
    for message in messages:
        try:
            event = json.loads(message.value())
            validate_event(event)
            if message.key().decode("utf-8") != event["sensor_id"]:
                continue
        except (ValueError, TypeError, AttributeError, KeyError):
            continue
        event_id = f"{message.topic()}:{message.partition()}:{message.offset()}"
        reasons = [name for name, threshold in ANOMALY_THRESHOLDS.items()
                   if event["measurements"][name] >= threshold]
        expected[event_id] = {
            "event_id": event_id, "sensor_id": event["sensor_id"],
            "timestamp": datetime.fromisoformat(event["timestamp"]),
            **event["location"], **event["measurements"], "status": event["status"],
            "source_topic": message.topic(), "source_partition": message.partition(),
            "source_offset": message.offset(), "is_anomaly": bool(reasons),
            "anomaly_reasons": reasons,
        }
    return expected


def verify_kafka(messages: list, expected: dict, topic: str) -> dict:
    actual = {}
    for message in messages:
        payload = json.loads(message.value())
        event_id = payload["event_id"]
        require(event_id in expected, f"Événement inattendu dans {topic}: {event_id}")
        require(message.key().decode("utf-8") == payload["sensor_id"], f"Clé Kafka incorrecte: {event_id}")
        payload["timestamp"] = datetime.fromisoformat(payload["timestamp"])
        require(all(payload[name] == value for name, value in expected[event_id].items()),
                f"Contenu incorrect dans {topic}: {event_id}")
        actual[event_id] = payload
    require(set(actual) == set(expected), f"Événements manquants dans {topic}")
    return actual


def verify_postgres(processed: dict, anomalies: dict) -> tuple[int, int]:
    with connect() as conn:
        with conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute("""SELECT event_id, sensor_id, timestamp, lat, lon, pm2_5, pm10, no2, o3,
                temperature, humidity, status, is_anomaly, anomaly_reasons,
                source_topic, source_partition, source_offset, kafka_timestamp
                FROM public.air_quality_measurements""")
            stored = {row["event_id"]: row for row in cursor.fetchall()}
            require(set(stored) == set(processed), "Les identifiants PostgreSQL diffèrent de processed_data")
            for event_id, row in stored.items():
                expected = processed[event_id].copy()
                if expected["kafka_timestamp"] is not None:
                    expected["kafka_timestamp"] = datetime.fromisoformat(expected["kafka_timestamp"])
                require(row == expected, f"Mesure PostgreSQL incorrecte: {event_id}")
            cursor.execute("SELECT event_id, sensor_id, timestamp, pm2_5, pm10, no2, o3, anomaly_reasons FROM public.air_quality_anomalies")
            stored_anomalies = {row["event_id"]: row for row in cursor.fetchall()}
            require(set(stored_anomalies) == set(anomalies), "Les identifiants PostgreSQL diffèrent de anomalies")
            for event_id, row in stored_anomalies.items():
                require(all(value == anomalies[event_id][name] for name, value in row.items()),
                        f"Anomalie PostgreSQL incorrecte: {event_id}")
    return len(stored), len(stored_anomalies)


def main() -> None:
    load_dotenv()
    started = time.perf_counter()
    raw_topic = os.getenv("KAFKA_TOPIC_RAW", "raw_data")
    processed_topic = os.getenv("KAFKA_TOPIC_PROCESSED", "processed_data")
    anomalies_topic = os.getenv("KAFKA_TOPIC_ANOMALIES", "anomalies")
    consumer = Consumer({**config(os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")),
                         "group.id": "ta13-etl-check-" + str(uuid.uuid4()), "enable.auto.commit": False})
    try:
        raw_messages = read_topic(consumer, raw_topic)
        processed_messages = read_topic(consumer, processed_topic)
        anomaly_messages = read_topic(consumer, anomalies_topic)
    finally:
        consumer.close()

    expected = expected_events(raw_messages)
    require(bool(expected), "La recette doit contenir au moins une mesure valide")
    processed = verify_kafka(processed_messages, expected, processed_topic)
    expected_anomalies = {key: value for key, value in expected.items() if value["is_anomaly"]}
    anomalies = verify_kafka(anomaly_messages, expected_anomalies, anomalies_topic)
    measurements_count, anomalies_count = verify_postgres(processed, anomalies)
    print(json.dumps({
        "ok": True, "raw_messages": len(raw_messages), "invalid_messages": len(raw_messages) - len(expected),
        "processed_messages": len(processed_messages), "anomaly_messages": len(anomaly_messages),
        "processed_duplicates": len(processed_messages) - len(processed),
        "anomaly_duplicates": len(anomaly_messages) - len(anomalies),
        "postgres_measurements": measurements_count, "postgres_anomalies": anomalies_count,
        "verification_seconds": round(time.perf_counter() - started, 3),
    }, indent=2))


if __name__ == "__main__":
    main()
