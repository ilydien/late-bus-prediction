CREATE SCHEMA IF NOT EXISTS lake_parquet.gold;

CREATE TABLE IF NOT EXISTS lake_parquet.gold.trip_delay_features (
    trip_key VARCHAR,
    snapshot_ts TIMESTAMP,
    route_id VARCHAR,
    direction_num INTEGER,
    hour_local INTEGER,
    dow_local INTEGER,
    deviation_now REAL,
    speed_kmh REAL,
    progress_pct REAL,
    time_since_start_min REAL,
    time_to_end_min REAL,
    trips_total INTEGER,
    median_headway_min REAL,
    median_scheduled_duration_min REAL,
    n_stops INTEGER,
    aadt_route_median REAL,
    aadt_route_max REAL,
    am_speed_ratio REAL,
    am_speed_route_median REAL,
    am_travel_time_per_km REAL,
    hour_sin REAL,
    hour_cos REAL,
    dow_sin REAL,
    dow_cos REAL,
    target_deviation_15m REAL,
    target_late_5 SMALLINT,
    split VARCHAR,
    service_date DATE
)
WITH (
    format = 'PARQUET',
    external_location = 's3a://wmata/gold_parquet_latest/trip_delay_features/',
    partitioned_by = ARRAY['service_date']
);

CREATE TABLE IF NOT EXISTS lake_parquet.gold.route_hourly_delay (
    route_id VARCHAR,
    hour_local INTEGER,
    trip_snapshots BIGINT,
    trips BIGINT,
    avg_deviation REAL,
    median_deviation REAL,
    p90_deviation REAL,
    on_time_pct REAL,
    late_pct REAL,
    avg_speed_kmh REAL,
    service_date DATE
)
WITH (
    format = 'PARQUET',
    external_location = 's3a://wmata/gold_parquet_latest/route_hourly_delay/',
    partitioned_by = ARRAY['service_date']
);

CREATE TABLE IF NOT EXISTS lake_parquet.gold.route_daily_reliability (
    route_id VARCHAR,
    trips BIGINT,
    avg_deviation REAL,
    median_deviation REAL,
    p90_deviation REAL,
    on_time_pct REAL,
    late_pct REAL,
    avg_speed_kmh REAL,
    service_date DATE
)
WITH (
    format = 'PARQUET',
    external_location = 's3a://wmata/gold_parquet_latest/route_daily_reliability/',
    partitioned_by = ARRAY['service_date']
);

CREATE TABLE IF NOT EXISTS lake_parquet.gold.route_ddot_features (
    route_id VARCHAR,
    aadt_route_median REAL,
    aadt_route_max REAL,
    am_speed_route_median REAL,
    am_speed_ratio REAL,
    am_travel_time_per_km REAL,
    n_aadt_segments INTEGER,
    n_speed_segments INTEGER
)
WITH (
    format = 'PARQUET',
    external_location = 's3a://wmata/gold_parquet_latest/route_ddot_features/'
);

CREATE TABLE IF NOT EXISTS lake_parquet.gold.model_predictions (
    input_record_id VARCHAR,
    predicted_at TIMESTAMP,
    trip_key VARCHAR,
    snapshot_ts TIMESTAMP,
    predicted_delay_min REAL,
    actual_delay_min REAL,
    abs_error REAL,
    predicted_late SMALLINT,
    actual_late SMALLINT,
    status VARCHAR,
    error VARCHAR,
    inference_run_id VARCHAR,
    model_version VARCHAR
)
WITH (
    format = 'PARQUET',
    external_location = 's3a://wmata/gold_parquet_latest/model_predictions/',
    partitioned_by = ARRAY['model_version']
);

CALL lake_parquet.system.sync_partition_metadata('gold', 'trip_delay_features', 'FULL');
CALL lake_parquet.system.sync_partition_metadata('gold', 'route_hourly_delay', 'FULL');
CALL lake_parquet.system.sync_partition_metadata('gold', 'route_daily_reliability', 'FULL');
CALL lake_parquet.system.sync_partition_metadata('gold', 'model_predictions', 'FULL');
