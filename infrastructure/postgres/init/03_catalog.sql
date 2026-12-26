-- Data Catalog schema and tables

CREATE SCHEMA IF NOT EXISTS catalog;

-- 1. datasets : description des sources de donnees
CREATE TABLE IF NOT EXISTS catalog.datasets (
    id SERIAL PRIMARY KEY,
    dataset_name VARCHAR(150) UNIQUE NOT NULL,
    description TEXT,
    source VARCHAR(100),
    owner VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. columns : description des colonnes
CREATE TABLE IF NOT EXISTS catalog.columns (
    id SERIAL PRIMARY KEY,
    dataset_id INTEGER REFERENCES catalog.datasets(id),
    column_name VARCHAR(150),
    data_type VARCHAR(100),
    description TEXT,
    nullable BOOLEAN
);

-- 3. lineage : tracabilite des donnees
CREATE TABLE IF NOT EXISTS catalog.lineage (
    id SERIAL PRIMARY KEY,
    source_dataset VARCHAR(150),
    target_dataset VARCHAR(150),
    transformation VARCHAR(255),
    execution_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 4. quality_metrics : metriques de qualite
CREATE TABLE IF NOT EXISTS catalog.quality_metrics (
    id SERIAL PRIMARY KEY,
    dataset_id INTEGER REFERENCES catalog.datasets(id),
    total_rows BIGINT,
    missing_values BIGINT,
    duplicate_rows BIGINT,
    completeness FLOAT,
    freshness TIMESTAMP,
    measured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
