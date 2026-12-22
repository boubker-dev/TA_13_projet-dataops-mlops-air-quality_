"""Tests KAN-7 hors ligne. Exécuter depuis la racine du dépôt avec unittest."""

from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from datetime import datetime, timezone
from io import StringIO
import json
import unittest
from unittest.mock import call, patch

from dataops.iot.simulator import Simulator, encode_event, main, validate_event


# Exemple du sujet pédagogique, pages 2 et 3.
SAMPLE = {
    "sensor_id": "CAP_001",
    "timestamp": "2024-01-15T14:30:00Z",
    "location": {"lat": 48.8566, "lon": 2.3522},
    "measurements": {
        "pm2_5": 12.5, "pm10": 25.3, "no2": 40.2, "o3": 80.1,
        "temperature": 22.5, "humidity": 65,
    },
    "status": "active",
}


class SimulatorTest(unittest.TestCase):
    def test_pdf_example_and_exact_keys(self):
        self.assertEqual(json.loads(encode_event(SAMPLE)), SAMPLE)
        event = Simulator().next_event()
        self.assertEqual(event.keys(), SAMPLE.keys())
        for field in ("location", "measurements"):
            self.assertEqual(event[field].keys(), SAMPLE[field].keys())
        self.assertEqual(event["status"], "active")
        self.assertRegex(event["timestamp"], r"\.\d{3}Z$")
        self.assertEqual(datetime.fromisoformat(event["timestamp"]).tzinfo, timezone.utc)

    def test_rotation_and_fixed_coordinates(self):
        sim = Simulator(sensors=3)
        rows = [sim.next_event() for _ in range(6)]
        self.assertEqual([r["sensor_id"] for r in rows], ["CAP_001", "CAP_002", "CAP_003"] * 2)
        coords = [r["location"] for r in rows]
        self.assertEqual(coords[:3], coords[3:])
        self.assertEqual(len({(p["lat"], p["lon"]) for p in coords}), 3)

    def test_seed_reproduces_values_and_injects_peaks(self):
        a, b = Simulator(seed=42), Simulator(seed=42)
        values = [a.next_event()["measurements"] for _ in range(100)]
        self.assertEqual(values, [b.next_event()["measurements"] for _ in range(100)])
        self.assertTrue(any(m["pm2_5"] >= 80 for m in values))
        self.assertTrue(any(m["pm2_5"] <= 20 for m in values))

    def test_high_but_valid_pollution_is_preserved(self):
        for rate in (0, 1):
            sim = Simulator(seed=123, anomaly_rate=rate)
            for _ in range(50):
                event = sim.next_event()
                self.assertEqual(json.loads(encode_event(event)), event)
                data = event["measurements"]
                self.assertEqual(data["pm2_5"] >= 80, bool(rate))
                self.assertGreaterEqual(data["pm10"], data["pm2_5"])

    def test_reject_invalid_fields_and_numbers(self):
        for field, value in [
            ("sensor_id", "sensor-x"), ("timestamp", "2026-02-31T00:00:00Z"),
            ("timestamp", "2026-12-16T15:32:00"), ("status", None),
            ("location", {"lat": 91, "lon": 1}), ("location", {"lat": 50, "lon": -181}),
            ("location", {"lat": False, "lon": 1}), ("measurements", {}), ("unexpected", "x"),
        ]:
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                validate_event({**SAMPLE, field: value})
        for field, value in [
            ("pm2_5", -1), ("pm10", 5), ("no2", True), ("humidity", 101),
            ("o3", float("nan")), ("o3", float("inf")), ("temperature", "20"),
        ]:
            event = deepcopy(SAMPLE)
            event["measurements"][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                encode_event(event)

    def test_reject_invalid_parameters(self):
        for n in (0, -1, True, 0.5):
            with self.assertRaises(ValueError):
                Simulator(sensors=n)
        for p in (-1, 1.1, float("nan"), False):
            with self.assertRaises(ValueError):
                Simulator(anomaly_rate=p)
        for option, text in (("--count", "-1"), ("--interval", "nan"), ("--interval", "-2")):
            with patch("sys.argv", ["simulator", option, text]), redirect_stderr(StringIO()):
                with self.assertRaises(SystemExit) as error:
                    main()
                self.assertEqual(error.exception.code, 2)

    def test_cli_json_lines_and_frequency(self):
        args = ["simulator", "--sensors", "2", "--count", "3", "--interval", "0.25"]
        output = StringIO()
        with patch("sys.argv", args), redirect_stdout(output), patch("time.sleep") as wait:
            main()
        self.assertEqual(wait.call_args_list, [call(0.25), call(0.25)])
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([row["sensor_id"] for row in rows], ["CAP_001", "CAP_002", "CAP_001"])
        for row in rows:
            validate_event(row)

    def test_continuous_mode_stops_cleanly_on_interrupt(self):
        output = StringIO()
        with patch("sys.argv", ["simulator", "--count", "0"]), redirect_stdout(output):
            with patch("time.sleep", side_effect=[None, None, KeyboardInterrupt]):
                main()
        self.assertEqual(len(output.getvalue().splitlines()), 3)


if __name__ == "__main__":
    unittest.main()
