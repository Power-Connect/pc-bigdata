CREATE TABLE IF NOT EXISTS powerconnect.dim_meters (
    meter_id        String,
    region          String,
    residence_type  String,
    connection_type String,
    owner_name      String,
    install_date    Date,
    is_active       UInt8 DEFAULT 1,
    as_of           DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(as_of)
ORDER BY (meter_id);
