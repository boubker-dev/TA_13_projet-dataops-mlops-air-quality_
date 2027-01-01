"""Recette Spark bornée KAN-37, pour des topics locaux de test à l'arrêt."""

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F

from dataops.streaming.consumer import (
    KAFKA_PACKAGE, clean_events, detect_anomalies, kafka_messages, validate_events,
)
from dataops.streaming.storage import connect, store_batch
from scripts.validate_etl import main as verify


def read_batch(spark, broker, topic):
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", broker)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "true")
            .load().select(F.col("key").cast("string").alias("kafka_key"),
                           F.col("value").cast("string").alias("raw_payload"),
                           "topic", "partition", "offset", F.col("timestamp").alias("kafka_timestamp")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true",
                        help="Écrire uniquement si les deux topics et les deux tables de sortie sont vides")
    parser.add_argument("--jars", type=Path, help="Répertoire des quatre dépendances Kafka déjà vérifiées")
    args = parser.parse_args()
    load_dotenv()
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    topics = [os.getenv(key, default) for key, default in (
        ("KAFKA_TOPIC_RAW", "raw_data"), ("KAFKA_TOPIC_PROCESSED", "processed_data"),
        ("KAFKA_TOPIC_ANOMALIES", "anomalies"))]
    if len(set(topics)) != 3:
        parser.error("Les trois topics doivent être distincts.")
    raw, processed, anomalies = topics
    builder = (SparkSession.builder.master("local[2]").appName("TA13-KAN37")
               .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false").config("spark.driver.bindAddress", "127.0.0.1")
               .config("spark.driver.host", "127.0.0.1"))
    if args.jars:
        names = ["spark-sql-kafka-0-10_2.12-3.5.8.jar", "spark-token-provider-kafka-0-10_2.12-3.5.8.jar",
                 "kafka-clients-3.4.1.jar", "commons-pool2-2.11.1.jar"]
        jars = [(args.jars / name).resolve() for name in names]
        if not all(path.is_file() for path in jars):
            parser.error("Dépendances Kafka incomplètes.")
        builder = builder.config("spark.driver.extraClassPath", os.pathsep.join(p.as_posix() for p in jars))
    else:
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        events = read_batch(spark, broker, raw)
        classified = detect_anomalies(clean_events(validate_events(events)))
        output = kafka_messages(classified, processed, anomalies).cache()
        counts = {row.topic: row["count"] for row in output.groupBy("topic").count().collect()}
        print("Résultat du calcul Spark", counts, flush=True)
        if not counts.get(processed):
            raise RuntimeError("Aucune mesure valide.")
        if not args.publish:
            return
        with connect() as db:
            nonempty = db.execute("SELECT EXISTS (SELECT FROM public.air_quality_measurements) "
                                  "OR EXISTS (SELECT FROM public.air_quality_anomalies)").fetchone()[0]
        if nonempty or any(read_batch(spark, broker, t).take(1) for t in (processed, anomalies)):
            raise RuntimeError("Sorties déjà alimentées. Aucune écriture lancée.")
        (output.write.format("kafka").option("kafka.bootstrap.servers", broker)
         .option("kafka.acks", "all").save())
        stored = read_batch(spark, broker, processed)
        store_batch(stored, 1)
        store_batch(stored, 2)  # Rejouer les mêmes identifiants dans PostgreSQL.
        verify()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
