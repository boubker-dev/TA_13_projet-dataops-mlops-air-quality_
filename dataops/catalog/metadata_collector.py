from __future__ import annotations

import os
import re
from datetime import datetime, timezone

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, URL

ALLOWED_SCHEMAS = {"public"}
IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

TABLE_CONFIG: dict[tuple[str, str], dict[str, str]] = {
    ("public", "air_quality_measurements"): {
        "unique_col": "event_id",
        "timestamp_col": "timestamp",
        "description": "Mesures de qualite de l air et metadonnees Kafka",
        "source": "IoT Sensors / Kafka",
    },
    ("public", "air_quality_anomalies"): {
        "unique_col": "event_id",
        "timestamp_col": "timestamp",
        "description": "Anomalies detectees sur les mesures de qualite de l air",
        "source": "public.air_quality_measurements",
    },
}


def build_engine() -> Engine:
    # Airflow reçoit les variables de Compose. Le fichier .env est facultatif sur l'hôte.
    if not os.getenv("POSTGRES_PASSWORD") and not os.getenv("DATABASE_URL"):
        try:
            from dotenv import load_dotenv
        except ImportError:
            pass
        else:
            load_dotenv()
    url = os.getenv("DATABASE_URL")
    if not url:
        url = URL.create(
            "postgresql+psycopg2",
            username=os.getenv("POSTGRES_USER", "air_quality_user"),
            password=os.getenv("POSTGRES_PASSWORD", ""),
            host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=os.getenv("POSTGRES_DB", "air_quality"),
        )
    return create_engine(url, pool_pre_ping=True)


def quote_ident(name: str) -> str:
    if not IDENT_RE.match(name):
        raise ValueError(f"Identifiant SQL invalide : {name}")
    return f'"{name}"'


def list_tables(engine: Engine) -> list[tuple[str, str]]:
    sql = text(
        """
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema = 'public'
          AND table_type = 'BASE TABLE'
        ORDER BY table_schema, table_name
        """
    )
    with engine.connect() as conn:
        rows = conn.execute(sql).fetchall()
    tables = [
        (schema, table)
        for schema, table in rows
        if schema in ALLOWED_SCHEMAS and (schema, table) in TABLE_CONFIG
    ]
    missing = sorted(set(TABLE_CONFIG) - set(tables))
    if missing:
        names = ", ".join(f"{schema}.{table}" for schema, table in missing)
        raise RuntimeError(f"Tables ETL absentes ou inaccessibles ({names}). Vérifier 01_etl.sql.")
    return tables


def list_columns(engine: Engine, schema: str, table: str) -> list[tuple[str, str, bool]]:
    sql = text(
        """
        SELECT column_name, data_type, (is_nullable = 'YES') AS nullable
        FROM information_schema.columns
        WHERE table_schema = :schema AND table_name = :table
        ORDER BY ordinal_position
        """
    )
    with engine.connect() as conn:
        rows = conn.execute(sql, {"schema": schema, "table": table}).fetchall()
    return [(r[0], r[1], bool(r[2])) for r in rows]


def compute_quality_metrics(engine: Engine, schema: str, table: str) -> dict:
    if (schema, table) not in TABLE_CONFIG:
        raise ValueError(f"Table non autorisée : {schema}.{table}")

    q_table = f"{quote_ident(schema)}.{quote_ident(table)}"
    cfg = TABLE_CONFIG[(schema, table)]
    columns = list_columns(engine, schema, table)
    if not columns:
        raise RuntimeError(f"Aucune colonne accessible pour {q_table}.")

    # PostgreSQL agrège les mesures sans charger toute la table dans le worker.
    # event_id est la clé primaire non nulle des deux tables de 01_etl.sql.
    populated = " + ".join(f"COUNT({quote_ident(name)})" for name, _, _ in columns)
    query = text(f"""
        SELECT COUNT(*), COUNT(*) * {len(columns)} - ({populated}),
               COUNT(*) - COUNT(DISTINCT {quote_ident(cfg['unique_col'])}),
               MAX({quote_ident(cfg['timestamp_col'])})
        FROM {q_table}
    """)
    with engine.connect() as conn:
        total_rows, missing_values, duplicate_rows, freshness = conn.execute(query).one()
    cells = total_rows * len(columns)
    completeness = round((cells - missing_values) / cells, 6) if cells else 0.0
    if freshness is not None and freshness.tzinfo is not None:
        freshness = freshness.astimezone(timezone.utc).replace(tzinfo=None)

    return {
        "total_rows": total_rows,
        "missing_values": missing_values,
        "duplicate_rows": duplicate_rows,
        "completeness": completeness,
        "freshness": freshness,
    }


def upsert_catalog(engine: Engine) -> None:
    tables = list_tables(engine)
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    with engine.begin() as conn:
        for schema, table in tables:
            cfg = TABLE_CONFIG[(schema, table)]
            dataset_id = conn.execute(
                text(
                    """
                    INSERT INTO catalog.datasets (dataset_name, description, source, owner)
                    VALUES (:name, :description, :source, :owner)
                    ON CONFLICT (dataset_name) DO UPDATE
                        SET description = EXCLUDED.description,
                            source = EXCLUDED.source
                    RETURNING id
                    """
                ),
                {
                    "name": table,
                    "description": cfg["description"],
                    "source": cfg["source"],
                    "owner": "Data Engineering",
                },
            ).scalar_one()

            columns = list_columns(engine, schema, table)
            conn.execute(
                text("DELETE FROM catalog.columns WHERE dataset_id = :dataset_id"),
                {"dataset_id": dataset_id},
            )
            for col_name, data_type, nullable in columns:
                conn.execute(
                    text(
                        """
                        INSERT INTO catalog.columns (dataset_id, column_name, data_type, description, nullable)
                        VALUES (:dataset_id, :col_name, :data_type, :description, :nullable)
                        """
                    ),
                    {
                        "dataset_id": dataset_id,
                        "col_name": col_name,
                        "data_type": data_type,
                        "description": f"Colonne {schema}.{table}.{col_name}",
                        "nullable": nullable,
                    },
                )

            metrics = compute_quality_metrics(engine, schema, table)
            conn.execute(
                text(
                    """
                    INSERT INTO catalog.quality_metrics (
                        dataset_id, total_rows, missing_values, duplicate_rows,
                        completeness, freshness, measured_at
                    )
                    VALUES (
                        :dataset_id, :total_rows, :missing_values, :duplicate_rows,
                        :completeness, :freshness, :measured_at
                    )
                    """
                ),
                {
                    "dataset_id": dataset_id,
                    "total_rows": metrics["total_rows"],
                    "missing_values": metrics["missing_values"],
                    "duplicate_rows": metrics["duplicate_rows"],
                    "completeness": metrics["completeness"],
                    "freshness": metrics["freshness"],
                    "measured_at": now,
                },
            )


if __name__ == "__main__":
    eng = build_engine()
    upsert_catalog(eng)
    print("Collecte des métadonnées et métriques terminée.")
