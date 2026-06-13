CREATE DATABASE IF NOT EXISTS powerconnect;

CREATE TABLE IF NOT EXISTS powerconnect.fact_meter_readings (
    meter_id          String,
    device_timestamp  DateTime,
    ingested_at       DateTime DEFAULT now(),
    voltage           Float32,
    current_a         Float32,
    power_w           Float32,
    energy_kwh        Float64,
    remaining_units   Float32,
    power_factor      Float32,
    frequency         Float32,
    temperature       Float32,
    signal_strength   Int8,
    battery_level     Int8,
    power_status      String,
    region            String,
    residence_type    String,
    connection_type   String,
    latitude          Float32,
    longitude         Float32,
    quality_flag      UInt8 DEFAULT 0,
    is_anomaly_cand   UInt8 DEFAULT 0,
    source            String DEFAULT 'mqtt'
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(device_timestamp)
ORDER BY (meter_id, device_timestamp)
SETTINGS index_granularity = 8192;
