CREATE TABLE IF NOT EXISTS powerconnect.dim_customer_segments (
    meter_id          String,
    segment_label     String,
    cluster_id        UInt8,
    avg_daily_kwh     Float32,
    avg_monthly_spend Float32,
    uptime_pct        Float32,
    segment_date      Date,
    model_version     String DEFAULT '1.0'
) ENGINE = ReplacingMergeTree(segment_date)
ORDER BY (meter_id);
