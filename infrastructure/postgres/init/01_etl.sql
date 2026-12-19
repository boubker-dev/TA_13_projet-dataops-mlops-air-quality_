CREATE TABLE IF NOT EXISTS public.air_quality_measurements (
    event_id TEXT PRIMARY KEY,
    sensor_id TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    lat DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lon DOUBLE PRECISION NOT NULL CHECK (lon BETWEEN -180 AND 180),
    pm2_5 DOUBLE PRECISION NOT NULL CHECK (pm2_5 >= 0 AND pm2_5 < 'Infinity'::double precision),
    pm10 DOUBLE PRECISION NOT NULL CHECK (pm10 >= pm2_5 AND pm10 < 'Infinity'::double precision),
    no2 DOUBLE PRECISION NOT NULL CHECK (no2 >= 0 AND no2 < 'Infinity'::double precision),
    o3 DOUBLE PRECISION NOT NULL CHECK (o3 >= 0 AND o3 < 'Infinity'::double precision),
    temperature DOUBLE PRECISION NOT NULL CHECK (temperature >= -273.15 AND temperature < 'Infinity'::double precision),
    humidity DOUBLE PRECISION NOT NULL CHECK (humidity BETWEEN 0 AND 100),
    status TEXT NOT NULL CHECK (status = 'active'),
    is_anomaly BOOLEAN NOT NULL,
    anomaly_reasons TEXT[] NOT NULL,
    source_topic TEXT NOT NULL,
    source_partition INTEGER NOT NULL CHECK (source_partition >= 0),
    source_offset BIGINT NOT NULL CHECK (source_offset >= 0),
    kafka_timestamp TIMESTAMPTZ,
    stored_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source_topic, source_partition, source_offset),
    CHECK (is_anomaly = (cardinality(anomaly_reasons) > 0)),
    CHECK (anomaly_reasons <@ ARRAY['pm2_5', 'pm10', 'no2', 'o3']::text[])
);

CREATE TABLE IF NOT EXISTS public.air_quality_anomalies (
    event_id TEXT PRIMARY KEY REFERENCES public.air_quality_measurements(event_id) ON DELETE CASCADE,
    sensor_id TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    pm2_5 DOUBLE PRECISION NOT NULL,
    pm10 DOUBLE PRECISION NOT NULL,
    no2 DOUBLE PRECISION NOT NULL,
    o3 DOUBLE PRECISION NOT NULL,
    anomaly_reasons TEXT[] NOT NULL CHECK (cardinality(anomaly_reasons) > 0)
);

CREATE INDEX IF NOT EXISTS air_quality_measurements_timestamp_idx
    ON public.air_quality_measurements (timestamp);
CREATE INDEX IF NOT EXISTS air_quality_measurements_sensor_timestamp_idx
    ON public.air_quality_measurements (sensor_id, timestamp);
CREATE INDEX IF NOT EXISTS air_quality_anomalies_timestamp_idx
    ON public.air_quality_anomalies (timestamp);
