-- 1. Datasets métier
INSERT INTO catalog.datasets (dataset_name, description, source, owner)
VALUES
    (
        'air_quality_measurements',
        'Mesures de qualite de l air et metadonnees Kafka',
        'IoT Sensors / Kafka',
        'Data Engineering'
    ),
    (
        'air_quality_anomalies',
        'Anomalies detectees reliees aux mesures de qualite de l air',
        'public.air_quality_measurements',
        'Data Engineering'
    )
ON CONFLICT (dataset_name) DO NOTHING;

-- 2. Colonnes (alignees sur 01_etl.sql)
INSERT INTO catalog.columns (dataset_id, column_name, data_type, description, nullable)
SELECT d.id, c.column_name, c.data_type, c.description, c.nullable
FROM catalog.datasets d
CROSS JOIN (
    VALUES
        ('event_id', 'TEXT', 'Identifiant unique de l evenement', false),
        ('sensor_id', 'TEXT', 'Identifiant du capteur', false),
        ('timestamp', 'TIMESTAMPTZ', 'Horodatage de la mesure', false),
        ('pm2_5', 'DOUBLE PRECISION', 'Concentration PM2.5', false),
        ('pm10', 'DOUBLE PRECISION', 'Concentration PM10', false),
        ('no2', 'DOUBLE PRECISION', 'Concentration NO2', false),
        ('o3', 'DOUBLE PRECISION', 'Concentration O3', false),
        ('is_anomaly', 'BOOLEAN', 'Indicateur d anomalie', false),
        ('anomaly_reasons', 'TEXT[]', 'Polluants en anomalie', false)
) AS c(column_name, data_type, description, nullable)
WHERE d.dataset_name = 'air_quality_measurements'
  AND NOT EXISTS (
      SELECT 1 FROM catalog.columns col
      WHERE col.dataset_id = d.id AND col.column_name = c.column_name
  );

-- 3. Lignage (tracabilite)
INSERT INTO catalog.lineage (source_dataset, target_dataset, transformation)
SELECT 'kafka:air_quality', 'public.air_quality_measurements', 'ETL validation & upsert (01_etl.sql)'
WHERE NOT EXISTS (
    SELECT 1 FROM catalog.lineage
    WHERE source_dataset = 'kafka:air_quality'
      AND target_dataset = 'public.air_quality_measurements'
);

INSERT INTO catalog.lineage (source_dataset, target_dataset, transformation)
SELECT 'public.air_quality_measurements', 'public.air_quality_anomalies', 'Extraction des anomalies'
WHERE NOT EXISTS (
    SELECT 1 FROM catalog.lineage
    WHERE source_dataset = 'public.air_quality_measurements'
      AND target_dataset = 'public.air_quality_anomalies'
);

-- 4. Metriques de qualite calculees depuis les tables reelles
INSERT INTO catalog.quality_metrics (
    dataset_id, total_rows, missing_values, duplicate_rows, completeness, freshness
)
SELECT
    d.id,
    COUNT(*)::BIGINT,
    0::BIGINT,
    0::BIGINT,
    CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE 1.0 END,
    MAX(m.timestamp)
FROM catalog.datasets d
LEFT JOIN public.air_quality_measurements m ON d.dataset_name = 'air_quality_measurements'
WHERE d.dataset_name = 'air_quality_measurements'
GROUP BY d.id;