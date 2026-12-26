from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

load_dotenv()

ALLOWED_SCHEMAS = {"public"}
IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

TABLE_CONFIG: dict[tuple[str, str], dict[str, str | None]] = {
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


def calculate_completeness(df: pd.DataFrame) -> float:
    total = df.size
    if total == 0:
        return 100.0

    missing = df.isna().sum().sum()
    return round(((total - missing) / total) * 100, 2)


def build_engine() -> Engine:
    url = os.getenv("DATABASE_URL")
    if not url:
        user = os.getenv("POSTGRES_USER", "air_quality_user")
        password = quote_plus(os.getenv("POSTGRES_PASSWORD", ""))
        host = os.getenv("POSTGRES_HOST", "127.0.0.1")
        port = os.getenv("POSTGRES_PORT", "5432")
        db = os.getenv("POSTGRES_DB", "air_quality")
        url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"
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
    return [
        (schema, table)
        for schema, table in rows
        if schema in ALLOWED_SCHEMAS and (schema, table) in TABLE_CONFIG
    ]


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


def _to_naive_utc(value) -> datetime | None:
    if value is None or pd.isna(value):
        return None
    ts = pd.Timestamp(value)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("UTC").tz_localize(None)
    return ts.to_pydatetime()


def compute_quality_metrics(engine: Engine, schema: str, table: str) -> dict:
    if (schema, table) not in TABLE_CONFIG:
        raise ValueError(f"Table non autorisée : {schema}.{table}")

    q_table = f"{quote_ident(schema)}.{quote_ident(table)}"
    cfg = TABLE_CONFIG[(schema, table)]
    df = pd.read_sql(f"SELECT * FROM {q_table}", engine)

    total_rows = int(len(df))
    if total_rows == 0:
        return {
            "total_rows": 0,
            "missing_values": 0,
            "duplicate_rows": 0,
            "completeness": 0.0,
            "freshness": None,
        }

    missing_values = int(df.isna().sum().sum())

    unique_col = cfg.get("unique_col")
    if unique_col and unique_col in df.columns:
        duplicate_rows = int(df.duplicated(subset=[unique_col]).sum())
    else:
        duplicate_rows = int(df.duplicated().sum())

    completeness_pct = calculate_completeness(df)
    completeness = round(completeness_pct / 100.0, 6)

    ts_col = cfg.get("timestamp_col")
    freshness = None
    if ts_col and ts_col in df.columns and not df[ts_col].dropna().empty:
        freshness = _to_naive_utc(df[ts_col].max())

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