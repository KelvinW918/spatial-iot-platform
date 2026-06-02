-- Conectarse a la base de datos del proyecto (la creará el compose automáticamente)
\c spatial_iot_db;

-- Habilitar extensión geoespacial
CREATE EXTENSION IF NOT EXISTS postgis;

-- Habilitar extensión de series temporales
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- Crear la tabla de telemetría cruda (RAW)
CREATE TABLE IF NOT EXISTS vehicle_telemetry_raw (
    vehicle_id   UUID NOT NULL,
    timestamp    TIMESTAMPTZ NOT NULL,
    geom         GEOMETRY(Point, 4326) NOT NULL,
    speed        REAL,
    status       VARCHAR(20) NOT NULL,
    created_at   TIMESTAMPTZ DEFAULT NOW()
);

-- Convertir la tabla en una Hypertable de TimescaleDB particionada cada 2 horas
SELECT create_hypertable(
    'vehicle_telemetry_raw', 
    'timestamp', 
    chunk_time_interval => INTERVAL '2 hours',
    if_not_exists => TRUE
);

-- Crear índices para acelerar búsquedas espaciales y temporales
CREATE INDEX IF NOT EXISTS idx_vehicle_telemetry_geom ON vehicle_telemetry_raw USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_vehicle_timestamp_id ON vehicle_telemetry_raw (vehicle_id, timestamp DESC);