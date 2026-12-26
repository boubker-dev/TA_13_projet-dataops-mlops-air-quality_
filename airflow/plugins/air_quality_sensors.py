"""
Sensors Apache Airflow personnalises - Projet TA13 (Phase 2 - KAN-19)

Objectifs :
1. AirQualityDataAvailabilitySensor : verifie la disponibilite des nouvelles donnees
   dans PostgreSQL pour la periode logique (ds) avant de lancer l'extraction.
2. StreamingCompletionSensor : attend la fin du traitement streaming/ETL pour la
   periode (table de suivi etl_streaming_status ou stabilite des mesures) avec
   limitation stricte du temps d'attente (timeout + poke_interval + mode reschedule).
"""

from __future__ import annotations

import logging
import os
from typing import Any

import psycopg2
from airflow.sensors.base import BaseSensorOperator

logger = logging.getLogger(__name__)


def _get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "air_quality"),
        user=os.getenv("POSTGRES_USER", "air_quality_user"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


class AirQualityDataAvailabilitySensor(BaseSensorOperator):
    """Verifie l'arrivee de nouvelles mesures qualite de l'air dans PostgreSQL."""

    template_fields = ("target_date",)

    def __init__(
        self,
        *,
        target_date: str = "{{ ds }}",
        min_records: int = 1,
        table_name: str = "air_quality_measurements",
        allow_fallback_when_table_missing: bool = True,
        poke_interval: int = 30,
        timeout: int = 600,
        mode: str = "reschedule",
        **kwargs: Any,
    ) -> None:
        super().__init__(
            poke_interval=poke_interval,
            timeout=timeout,
            mode=mode,
            **kwargs,
        )
        self.target_date = target_date
        self.min_records = min_records
        self.table_name = table_name
        self.allow_fallback_when_table_missing = allow_fallback_when_table_missing

    def poke(self, context: dict[str, Any]) -> bool:
        with _get_pg_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables
                        WHERE table_schema = 'public' AND table_name = %s
                    );
                    """,
                    (self.table_name,),
                )
                table_exists = cur.fetchone()[0]

                if not table_exists:
                    if self.allow_fallback_when_table_missing:
                        logger.info(
                            "[Sensor KAN-19] Table '%s' absente (mode pre-integration ETL) : "
                            "validation autorisee pour %s.",
                            self.table_name,
                            self.target_date,
                        )
                        return True
                    logger.warning(
                        "[Sensor KAN-19] Table '%s' absente : en attente de l'ETL pour %s.",
                        self.table_name,
                        self.target_date,
                    )
                    return False

                cur.execute(
                    f"SELECT COUNT(*) FROM {self.table_name} WHERE DATE(timestamp) = %s;",
                    (self.target_date,),
                )
                count = int(cur.fetchone()[0])

        logger.info(
            "[Sensor KAN-19] Disponibilite des donnees pour %s : %d enregistrements (seuil=%d)",
            self.target_date,
            count,
            self.min_records,
        )
        return count >= self.min_records


class StreamingCompletionSensor(BaseSensorOperator):
    """Attend la fin du traitement streaming/ETL pour la periode donnee."""

    template_fields = ("target_date",)

    def __init__(
        self,
        *,
        target_date: str = "{{ ds }}",
        status_table: str = "etl_streaming_status",
        allow_fallback_when_table_missing: bool = True,
        poke_interval: int = 30,
        timeout: int = 600,
        mode: str = "reschedule",
        **kwargs: Any,
    ) -> None:
        super().__init__(
            poke_interval=poke_interval,
            timeout=timeout,
            mode=mode,
            **kwargs,
        )
        self.target_date = target_date
        self.status_table = status_table
        self.allow_fallback_when_table_missing = allow_fallback_when_table_missing

    def poke(self, context: dict[str, Any]) -> bool:
        with _get_pg_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables
                        WHERE table_schema = 'public' AND table_name = %s
                    );
                    """,
                    (self.status_table,),
                )
                table_exists = cur.fetchone()[0]

                if not table_exists:
                    if self.allow_fallback_when_table_missing:
                        logger.info(
                            "[Sensor KAN-19] Table de statut '%s' absente (mode pre-integration ETL) : "
                            "fin de traitement consideree validee pour %s.",
                            self.status_table,
                            self.target_date,
                        )
                        return True
                    logger.warning(
                        "[Sensor KAN-19] Table de statut '%s' absente : attente pour %s.",
                        self.status_table,
                        self.target_date,
                    )
                    return False

                cur.execute(
                    f"""
                    SELECT status
                    FROM {self.status_table}
                    WHERE period_date = %s
                    ORDER BY updated_at DESC
                    LIMIT 1;
                    """,
                    (self.target_date,),
                )
                row = cur.fetchone()

        status = row[0] if row else None
        is_done = status in ("COMPLETED", "SUCCESS", "DONE")
        logger.info(
            "[Sensor KAN-19] Statut streaming pour %s : %s (termine=%s)",
            self.target_date,
            status,
            is_done,
        )
        return is_done
