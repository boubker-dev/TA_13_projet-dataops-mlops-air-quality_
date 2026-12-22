"""KAN-5. Créer les trois topics sans écraser les données existantes."""
import argparse
import json
import os
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

TOPICS = ("raw_data", "processed_data", "anomalies")
DEFAULT_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


def config(broker):
    # Docker Desktop publie le listener sur IPv4, même si localhost résout aussi ::1.
    return {"bootstrap.servers": broker, "broker.address.family": "v4",
            "client.id": "ta13-ingestion"}


def ensure_topics(broker=DEFAULT_BROKER, *, check_only=False):
    admin = AdminClient(config(broker))
    initial = admin.list_topics(timeout=10)
    missing = [t for t in TOPICS if t not in initial.topics]
    if missing and check_only:
        raise RuntimeError("Topics absents : " + ", ".join(missing))
    if missing:
        jobs = admin.create_topics(
            [NewTopic(t, num_partitions=1, replication_factor=1) for t in missing],
            operation_timeout=10, request_timeout=15)
        for job in jobs.values():
            try:
                job.result(timeout=18)
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
    deadline = time.monotonic() + 15
    while True:
        meta = admin.list_topics(timeout=8)
        if all(t in meta.topics and not meta.topics[t].error and meta.topics[t].partitions
               and all(p.leader >= 0 and p.isrs and not p.error
                       for p in meta.topics[t].partitions.values()) for t in TOPICS):
            break
        if time.monotonic() > deadline:
            raise TimeoutError("Un topic ne possède pas de réplique synchronisée.")
        time.sleep(0.4)
    return {"ok": True, "missing_before": missing, "broker_count": len(meta.brokers),
            "topics": {t: [{"partition": p.id, "leader": p.leader,
                             "replicas": list(p.replicas), "isr": list(p.isrs)}
                            for p in meta.topics[t].partitions.values()] for t in TOPICS}}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--bootstrap", default=DEFAULT_BROKER)
    cli.add_argument("--check-only", action="store_true")
    args = cli.parse_args()
    try:
        print(json.dumps(ensure_topics(args.bootstrap, check_only=args.check_only), indent=2))
    except (KafkaException, RuntimeError, TimeoutError, ValueError) as exc:
        cli.exit(1, f"Échec du contrôle Kafka : {exc}\n")
