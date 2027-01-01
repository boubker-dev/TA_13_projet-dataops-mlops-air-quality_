"""Contrats du catalogue sans démarrer Airflow ni contacter une base du projet."""

import runpy
import sqlite3
import sys
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]


class CatalogTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Isoler les imports du DAG, y compris sur un hôte sans Airflow.
        modules = {
            "airflow": MagicMock(),
            "airflow.operators.python": MagicMock(),
            "sqlalchemy": MagicMock(text=lambda sql: sql),
            "sqlalchemy.engine": MagicMock(),
        }
        with patch.dict(sys.modules, modules), patch.object(sys, "path", sys.path.copy()):
            cls.dag = runpy.run_path(str(ROOT / "airflow/dags/catalog_metadata_dag.py"))
            cls.collector = sys.modules["dataops.catalog.metadata_collector"]

    def test_missing_etl_table_blocks_discovery(self):
        engine = MagicMock()
        rows = engine.connect.return_value.__enter__.return_value.execute.return_value
        for available in ([], [("public", "air_quality_measurements")]):
            rows.fetchall.return_value = available
            with self.assertRaisesRegex(RuntimeError, "air_quality_anomalies"):
                self.collector.list_tables(engine)
        rows.fetchall.return_value = list(self.collector.TABLE_CONFIG) + [("public", "other")]
        self.assertEqual(self.collector.list_tables(engine), list(self.collector.TABLE_CONFIG))

    def test_lineage_uses_the_three_kafka_topics(self):
        ti = MagicMock()
        edges = self.dag["extract_lineage"](ti=ti)
        ti.xcom_push.assert_called_once_with(key="lineage_edges", value=edges)
        topics = {
            edge[field] for edge in edges for field in ("source_dataset", "target_dataset")
            if edge[field].startswith("kafka:")
        }
        self.assertEqual(topics, {"kafka:raw_data", "kafka:processed_data", "kafka:anomalies"})
        self.assertEqual(len(edges), 8)
        sources = {edge["source_dataset"] for edge in edges
                   if edge["target_dataset"] == "public.air_quality_anomalies"}
        self.assertEqual(sources, {"kafka:processed_data"})

    def test_missing_metadata_blocks_writes(self):
        ti = MagicMock()
        datasets = [{"schema": "public", "table": name} for _, name in self.collector.TABLE_CONFIG]
        for available in (datasets[:1], datasets):
            ti.xcom_pull.side_effect = [available, {}, {}, self.dag["extract_lineage"](ti=ti)]
            with self.assertRaisesRegex(ValueError, "Collecte incomplète|Métadonnées"):
                self.dag["update_catalog"](ti=ti)

    def test_quality_aggregates_empty_table_null_duplicate_and_utc(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("ATTACH DATABASE ':memory:' AS public")
        db.execute("CREATE TABLE public.air_quality_measurements (event_id TEXT, timestamp TEXT, pm10 REAL)")
        columns = [("event_id", "text", False), ("timestamp", "timestamp", False), ("pm10", "real", True)]

        def execute(statement):
            # Reproduire le datetime que renvoie psycopg2 pour MAX(timestamptz).
            total, missing, duplicates, latest = db.execute(str(statement)).fetchone()
            result = MagicMock()
            result.one.return_value = (total, missing, duplicates, datetime.fromisoformat(latest) if latest else None)
            return result

        engine = MagicMock()
        engine.connect.return_value.__enter__.return_value.execute.side_effect = execute
        with patch.object(self.collector, "list_columns", return_value=columns):
            empty = self.collector.compute_quality_metrics(engine, "public", "air_quality_measurements")
            self.assertEqual(empty["completeness"], 0.0)
            self.assertIsNone(empty["freshness"])
            db.executemany(
                "INSERT INTO public.air_quality_measurements VALUES (?, ?, ?)",
                [("a", "2026-12-30T15:00:00+01:00", None), ("a", "2026-12-30T16:00:00+01:00", 12)],
            )
            metrics = self.collector.compute_quality_metrics(engine, "public", "air_quality_measurements")
            self.assertEqual(metrics, {
                "total_rows": 2, "missing_values": 1, "duplicate_rows": 1,
                "completeness": 0.833333, "freshness": datetime(2026, 12, 30, 15),
            })
