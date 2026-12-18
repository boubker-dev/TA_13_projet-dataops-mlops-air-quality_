import json
import unittest

try:
    import pyspark
except ModuleNotFoundError:
    raise unittest.SkipTest("Installer requirements-streaming.txt pour exécuter les tests Spark")

from pyspark.sql import SparkSession

from dataops.streaming.consumer import air_quality_metrics, clean_events, validate_events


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


if __name__ == "__main__":
    unittest.main()
