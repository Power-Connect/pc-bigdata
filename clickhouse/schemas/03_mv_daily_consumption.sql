-- Destination table for the materialized view
CREATE TABLE IF NOT EXISTS powerconnect.mv_daily_consumption_data (
    meter_id        String,
    reading_date    Date,
    region          String,
    residence_type  String,
    total_consumption AggregateFunction(sum, Float64),
    peak_power      AggregateFunction(max, Float32),
    avg_power       AggregateFunction(avg, Float32),
    min_power       AggregateFunction(min, Float32),
    reading_count   AggregateFunction(count),
    avg_voltage     AggregateFunction(avg, Float32),
    avg_power_factor AggregateFunction(avg, Float32),
    clean_readings  AggregateFunction(sum, UInt8)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(reading_date)
ORDER BY (meter_id, reading_date);

CREATE MATERIALIZED VIEW IF NOT EXISTS powerconnect.mv_daily_consumption
TO powerconnect.mv_daily_consumption_data
AS SELECT
    meter_id,
    toDate(device_timestamp)             AS reading_date,
    region,
    residence_type,
    sumState(energy_kwh)                 AS total_consumption,
    maxState(power_w)                    AS peak_power,
    avgState(power_w)                    AS avg_power,
    minState(power_w)                    AS min_power,
    countState()                         AS reading_count,
    avgState(voltage)                    AS avg_voltage,
    avgState(power_factor)               AS avg_power_factor,
    sumState(toUInt8(quality_flag = 0))  AS clean_readings
FROM powerconnect.fact_meter_readings
GROUP BY meter_id, toDate(device_timestamp), region, residence_type;
