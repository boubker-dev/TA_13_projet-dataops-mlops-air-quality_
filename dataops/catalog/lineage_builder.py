from __future__ import annotations

from datetime import datetime, timezone
from sqlalchemy import text
from sqlalchemy.engine import Engine

LINEAGE_PIPELINE_EDGES: list[tuple[str, str, str]] = [
    ("IoT Sensors", "kafka:raw_data", "Ingestion télémétrie capteurs"),
    ("kafka:raw_data", "Spark ETL", "Lecture flux brut Kafka"),
    ("Spark ETL", "kafka:processed_data", "Validation & normalisation des mesures"),
    ("Spark ETL", "kafka:anomalies", "Filtrage & détection des anomalies"),
    ("kafka:processed_data", "public.air_quality_measurements", "Upsert ETL vers PostgreSQL"),
    ("kafka:processed_data", "public.air_quality_anomalies", "Upsert des mesures avec is_anomaly=true"),
    ("public.air_quality_measurements", "catalog.quality_metrics", "Collecte métadonnées & qualité"),
    ("public.air_quality_anomalies", "catalog.quality_metrics", "Collecte métadonnées & qualité"),
]


def get_lineage_edges() -> list[dict[str, str]]:
    return [
        {
            "source_dataset": src,
            "target_dataset": dst,
            "transformation": transform,
        }
        for src, dst, transform in LINEAGE_PIPELINE_EDGES
    ]


def upsert_lineage(engine: Engine, execution_date: datetime | None = None) -> int:
    exec_dt = execution_date or datetime.now(timezone.utc).replace(tzinfo=None)
    inserted = 0

    with engine.begin() as conn:
        for src, dst, transform in LINEAGE_PIPELINE_EDGES:
            exists = conn.execute(
                text(
                    """
                    SELECT 1
                    FROM catalog.lineage
                    WHERE source_dataset = :src
                      AND target_dataset = :dst
                      AND transformation = :tr
                    LIMIT 1
                    """
                ),
                {"src": src, "dst": dst, "tr": transform},
            ).scalar()

            if not exists:
                conn.execute(
                    text(
                        """
                        INSERT INTO catalog.lineage (
                            source_dataset, target_dataset, transformation, execution_date
                        )
                        VALUES (:src, :dst, :tr, :exec_date)
                        """
                    ),
                    {
                        "src": src,
                        "dst": dst,
                        "tr": transform,
                        "exec_date": exec_dt,
                    },
                )
                inserted += 1

    return inserted