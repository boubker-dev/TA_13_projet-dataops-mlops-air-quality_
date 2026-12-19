import json
import unittest

try:
    import pyspark
except ModuleNotFoundError:
    raise unittest.SkipTest("Installer requirements-streaming.txt pour exécuter les tests Spark")

from pyspark.sql import SparkSession

from dataops.streaming.consumer import (
    ANOMALY_THRESHOLDS, air_quality_metrics, clean_events, detect_anomalies,
    kafka_messages, validate_events,
)
from dataops.streaming.storage import decode_processed


def event(pm25=10.0, sensor_id="CAP_001", timestamp="2026-12-18T12:00:05Z"):
    return {
        "sensor_id": sensor_id,
        "timestamp": timestamp,
        "location": {"lat": 30.4, "lon": -9.6},
        "measurements": {
            "pm2_5": pm25, "pm10": pm25 + 10, "no2": 20, "o3": 40,
            "temperature": 23, "humidity": 60,
        },
        "status": "active",
    }


class StreamingTransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("TA13-Streaming-Tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def messages(self, records):
        return self.spark.createDataFrame([
            (key, payload, "raw_data", 0, offset, None)
            for offset, (key, payload) in enumerate(records)
        ], "kafka_key string, raw_payload string, topic string, partition int, offset long, kafka_timestamp timestamp")

    def test_rejects_invalid_data_and_preserves_valid_pollution_peaks(self):
        missing = event()
        del missing["measurements"]["humidity"]
        invalid = event()
        invalid["measurements"]["humidity"] = 101
        records = [
            ("CAP_001", json.dumps(event(150))),
            ("CAP_001", json.dumps(missing)),
            ("CAP_001", json.dumps(invalid)),
            ("CAP_001", json.dumps(event(-1))),
            ("CAP_001", json.dumps(event(timestamp="2026-02-30T12:00:05Z"))),
            ("CAP_002", json.dumps(event())),
            ("CAP_001", "{invalid"),
            ("CAP_001", json.dumps(event(float("inf")))),
        ]
        validated = validate_events(self.messages(records))
        rows = {row.offset: row for row in validated.collect()}
        self.assertTrue(rows[0].is_valid)
        self.assertIn("humidite_invalide", rows[1].validation_errors)
        self.assertIn("humidite_invalide", rows[2].validation_errors)
        self.assertIn("pm2_5_invalide", rows[3].validation_errors)
        self.assertIn("timestamp_invalide", rows[4].validation_errors)
        self.assertIn("cle_kafka_invalide", rows[5].validation_errors)
        self.assertIn("json_invalide", rows[6].validation_errors)
        self.assertFalse(rows[7].is_valid)
        clean = clean_events(validated).collect()
        self.assertEqual(len(clean), 1)
        self.assertEqual(clean[0].pm2_5, 150.0)
        self.assertEqual(clean[0].offset, 0)

    def test_metrics_group_valid_data_by_sensor_and_minute(self):
        events = [event(10), event(30), event(100, "CAP_002"),
                  event(70, timestamp="2026-12-18T12:01:05.123Z"), event(-1)]
        records = [(record["sensor_id"], json.dumps(record)) for record in events]
        clean = clean_events(validate_events(self.messages(records)))
        result = air_quality_metrics(clean).collect()
        self.assertEqual(len(result), 3)
        first = next(row for row in result if row.sensor_id == "CAP_001" and row.measurement_count == 2)
        self.assertEqual(first.avg_pm2_5, 20.0)
        self.assertEqual(first.max_pm2_5, 30.0)
        self.assertEqual(first.avg_pm10, 30.0)
        self.assertEqual(first.max_pm10, 40.0)
        self.assertEqual(sum(row.measurement_count for row in result), 4)

    def test_anomaly_rules_and_kafka_routing(self):
        multiple = event(90, "CAP_002")
        multiple["measurements"].update(no2=80, o3=120)
        events = [event(10), event(50), multiple, event(-1)]
        records = [(record["sensor_id"], json.dumps(record)) for record in events]
        cleaned = clean_events(validate_events(self.messages(records)))

        classified = detect_anomalies(cleaned)
        results = {row.offset: row for row in classified.collect()}
        self.assertEqual(set(results), {0, 1, 2})
        self.assertFalse(results[0].is_anomaly)
        self.assertEqual(results[0].anomaly_reasons, [])
        self.assertTrue(results[1].is_anomaly)
        self.assertEqual(results[1].anomaly_reasons, ["pm2_5"])
        self.assertTrue(results[2].is_anomaly)
        self.assertEqual(results[2].anomaly_reasons, ["pm2_5", "pm10", "no2", "o3"])

        output = kafka_messages(classified, "processed_data", "anomalies").collect()
        messages = {(row.topic, json.loads(row.value)["event_id"]): (row.key, json.loads(row.value))
                    for row in output}
        self.assertEqual(len(output), 5)
        self.assertEqual(set(messages), {
            ("processed_data", "raw_data:0:0"), ("processed_data", "raw_data:0:1"),
            ("processed_data", "raw_data:0:2"), ("anomalies", "raw_data:0:1"),
            ("anomalies", "raw_data:0:2"),
        })
        key, payload = messages[("processed_data", "raw_data:0:2")]
        self.assertEqual(key, "CAP_002")
        self.assertEqual(payload["timestamp"], "2026-12-18T12:00:05.000Z")
        self.assertEqual(payload["source_topic"], "raw_data")
        self.assertEqual(payload["source_partition"], 0)
        self.assertEqual(payload["source_offset"], 2)
        self.assertEqual(payload["anomaly_reasons"], ["pm2_5", "pm10", "no2", "o3"])
        self.assertTrue(payload["is_anomaly"])
        self.assertEqual(messages[("anomalies", "raw_data:0:2")], (key, payload))
        self.assertEqual(decode_processed(key, json.dumps(payload)), payload)
        with self.assertRaises(ValueError):
            decode_processed("CAP_999", json.dumps(payload))
        with self.assertRaises(ValueError):
            decode_processed(key, json.dumps({**payload, "is_anomaly": False}))

    def test_custom_anomaly_threshold(self):
        record = event(30)
        cleaned = clean_events(validate_events(self.messages([("CAP_001", json.dumps(record))])))
        thresholds = {**ANOMALY_THRESHOLDS, "pm2_5": 30.0}
        result = detect_anomalies(cleaned, thresholds).first()
        self.assertEqual(result.anomaly_reasons, ["pm2_5"])
        self.assertTrue(result.is_anomaly)


if __name__ == "__main__":
    unittest.main()
