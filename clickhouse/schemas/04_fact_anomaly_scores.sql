CREATE TABLE IF NOT EXISTS powerconnect.fact_anomaly_scores (
    meter_id         String,
    score_date       Date,
    anomaly_type     String,
    anomaly_score    Float32,
    triggered_rules  String,
    is_confirmed     UInt8 DEFAULT 0
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(score_date)
ORDER BY (meter_id, score_date);
