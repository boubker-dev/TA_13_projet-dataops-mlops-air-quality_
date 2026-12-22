"""KAN-10 à KAN-15 : traitement Kafka et persistance PostgreSQL."""

import argparse
import math
import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T


KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8"
POLLUTANTS = ("pm2_5", "pm10", "no2", "o3")
MEASUREMENTS = (*POLLUTANTS, "temperature", "humidity")
# Seuils pédagogiques en µg/m³ adaptés aux pics du simulateur.
ANOMALY_THRESHOLDS = {"pm2_5": 50.0, "pm10": 75.0, "no2": 80.0, "o3": 120.0}
EVENT_SCHEMA = T.StructType([
    T.StructField("sensor_id", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("location", T.StructType([
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
    ])),
    T.StructField("measurements", T.StructType([
        T.StructField(name, T.DoubleType()) for name in MEASUREMENTS
    ])),
    T.StructField("status", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),
])


def read_kafka(spark: SparkSession, broker: str, topic: str, offsets: str) -> DataFrame:
    """Lire les nouveaux messages en conservant leur identité Kafka."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", topic)
        .option("startingOffsets", offsets)
        .option("failOnDataLoss", "true")
        .load()
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_payload"),
            "topic", "partition", "offset",
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )


def finite(name: str):
    value = F.col(name)
    return value.isNotNull() & ~F.isnan(value) & (F.abs(value) < float("inf"))


def validate_events(messages: DataFrame) -> DataFrame:
    """Aplatir le JSON, normaliser ses chaînes et annoter les motifs de rejet."""
    parsed = messages.withColumn("event", F.from_json(
        "raw_payload", EVENT_SCHEMA,
        {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record",
         "allowNonNumericNumbers": "false", "allowSingleQuotes": "false"},
    ))
    rows = parsed.select(
        "*",
        F.trim("event.sensor_id").alias("sensor_id"),
        F.trim("event.timestamp").alias("timestamp_text"),
        F.lower(F.trim("event.status")).alias("status"),
        F.col("event.location.lat").alias("lat"),
        F.col("event.location.lon").alias("lon"),
        *(F.col(f"event.measurements.{name}").alias(name) for name in MEASUREMENTS),
    ).withColumn("event_time", F.try_to_timestamp(
        "timestamp_text", F.lit("yyyy-MM-dd'T'HH:mm:ss[.SSS]'Z'"),
    ))

    rules = [
        (F.col("event").isNotNull() & F.col("event._corrupt_record").isNull(), "json_invalide"),
        (F.col("sensor_id").rlike(r"^CAP_[0-9]{3,}$"), "sensor_id_invalide"),
        (F.col("kafka_key") == F.col("sensor_id"), "cle_kafka_invalide"),
        (F.col("event_time").isNotNull() & F.col("timestamp_text").rlike(
            r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3})?Z$"
        ), "timestamp_invalide"),
        (F.col("status") == "active", "statut_invalide"),
        (finite("lat") & F.col("lat").between(-90, 90), "latitude_invalide"),
        (finite("lon") & F.col("lon").between(-180, 180), "longitude_invalide"),
        *((finite(name) & (F.col(name) >= 0), f"{name}_invalide") for name in POLLUTANTS),
        (F.col("pm10") >= F.col("pm2_5"), "particules_incoherentes"),
        (finite("temperature") & (F.col("temperature") >= -273.15), "temperature_invalide"),
        (finite("humidity") & F.col("humidity").between(0, 100), "humidite_invalide"),
    ]

    return (
        rows.withColumn("validation_errors", F.array_compact(F.array(*[
            F.when(~F.coalesce(condition, F.lit(False)), F.lit(reason))
            for condition, reason in rules
        ])))
        .withColumn("is_valid", F.size("validation_errors") == 0)
        .drop("event", "timestamp_text")
    )


def clean_events(validated: DataFrame) -> DataFrame:
    """Conserver les mesures valides, y compris les pics de pollution."""
    return validated.filter("is_valid").select(
        "sensor_id", "event_time", "lat", "lon", *MEASUREMENTS, "status",
        "topic", "partition", "offset", "kafka_timestamp",
    )


def air_quality_metrics(cleaned: DataFrame, window_duration: str = "1 minute",
                        lateness: str = "2 minutes") -> DataFrame:
    """Calculer les moyennes et pics par capteur et fenêtre temporelle."""
    if cleaned.isStreaming:
        cleaned = cleaned.withWatermark("event_time", lateness)

    aggregates = [F.count("*").alias("measurement_count")]
    metric_names = ["measurement_count"]
    for name in MEASUREMENTS:
        aggregates.extend([
            F.avg(name).alias(f"avg_{name}"),
            F.max(name).alias(f"max_{name}"),
        ])
        metric_names.extend([f"avg_{name}", f"max_{name}"])

    return (
        cleaned.groupBy("sensor_id", F.window("event_time", window_duration))
        .agg(*aggregates)
        .select("sensor_id", F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"), *metric_names)
    )


def detect_anomalies(cleaned: DataFrame, thresholds: dict[str, float] | None = None) -> DataFrame:
    """Identifier les polluants dont la concentration atteint le seuil métier."""
    thresholds = ANOMALY_THRESHOLDS if thresholds is None else thresholds
    reasons = [
        F.when(F.col(name) >= F.lit(thresholds[name]), F.lit(name))
        for name in POLLUTANTS
    ]
    return (cleaned.withColumn("anomaly_reasons", F.array_compact(F.array(*reasons)))
            .withColumn("is_anomaly", F.size("anomaly_reasons") > 0))


def kafka_messages(classified: DataFrame, processed_topic: str, anomalies_topic: str) -> DataFrame:
    """Publier chaque mesure valide et une copie de chaque anomalie."""
    payload = F.struct(
        F.concat_ws(":", "topic", F.col("partition").cast("string"),
                    F.col("offset").cast("string")).alias("event_id"),
        "sensor_id", F.col("event_time").alias("timestamp"),
        "lat", "lon", *MEASUREMENTS, "status", "is_anomaly", "anomaly_reasons",
        F.col("topic").alias("source_topic"), F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"), "kafka_timestamp",
    )
    destinations = F.when(
        F.col("is_anomaly"), F.array(F.lit(processed_topic), F.lit(anomalies_topic)),
    ).otherwise(F.array(F.lit(processed_topic)))

    return classified.select(
        F.col("sensor_id").alias("key"),
        F.to_json(payload, {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", "timeZone": "UTC",
                            "ignoreNullFields": "false"}).alias("value"),
        F.explode(destinations).alias("topic"),
    )


def show_batch(batch: DataFrame, batch_id: int) -> None:
    print(f"\nMicro-lot {batch_id}", flush=True)
    batch.show(20, truncate=False)


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_RAW", "raw_data"))
    parser.add_argument("--view", choices=("validation", "metrics", "publish", "storage"), default="metrics")
    parser.add_argument("--processed-topic", default=os.getenv("KAFKA_TOPIC_PROCESSED", "processed_data"))
    parser.add_argument("--anomalies-topic", default=os.getenv("KAFKA_TOPIC_ANOMALIES", "anomalies"))
    for name, threshold in ANOMALY_THRESHOLDS.items():
        parser.add_argument(f"--{name.replace('_', '-')}-threshold", type=float, default=threshold)
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--checkpoint-dir", type=Path, default=None)
    parser.add_argument("--window", default="1 minute")
    parser.add_argument("--lateness", default="2 minutes")
    parser.add_argument("--once", action="store_true", help="Traiter les messages disponibles puis terminer")
    args = parser.parse_args()
    thresholds = {name: getattr(args, f"{name}_threshold") for name in POLLUTANTS}
    if args.view == "publish":
        if not all(math.isfinite(value) and value > 0 for value in thresholds.values()):
            parser.error("Les seuils d'anomalie doivent être finis et strictement positifs")
        if len({args.topic, args.processed_topic, args.anomalies_topic}) != 3:
            parser.error("Les trois topics Kafka doivent être distincts")

    spark = (SparkSession.builder.appName("TA13-AirQuality-ETL")
             .master("local[2]")
             .config("spark.jars.packages", KAFKA_PACKAGE)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    try:
        if args.view == "storage":
            from dataops.streaming.storage import initialize_schema, store_batch

            initialize_schema()
            messages = read_kafka(spark, args.bootstrap, args.processed_topic, args.starting_offsets)
            writer = messages.writeStream.outputMode("append").foreachBatch(store_batch)
        else:
            messages = read_kafka(spark, args.bootstrap, args.topic, args.starting_offsets)
            validated = validate_events(messages)
            if args.view == "validation":
                output = validated.drop("raw_payload")
                writer = output.writeStream.outputMode("append").foreachBatch(show_batch)
            elif args.view == "metrics":
                output = air_quality_metrics(clean_events(validated), args.window, args.lateness)
                writer = output.writeStream.outputMode("update").foreachBatch(show_batch)
            else:
                classified = detect_anomalies(clean_events(validated), thresholds)
                output = kafka_messages(classified, args.processed_topic, args.anomalies_topic)
                writer = (output.writeStream.outputMode("append").format("kafka")
                          .option("kafka.bootstrap.servers", args.bootstrap)
                          .option("kafka.acks", "all"))

        checkpoint = args.checkpoint_dir or Path("preuves/streaming") / args.view
        writer = writer.option("checkpointLocation", str(checkpoint.resolve()))
        writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime="5 seconds")
        query = writer.start()
        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
