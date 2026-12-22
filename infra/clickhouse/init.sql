CREATE DATABASE IF NOT EXISTS traffic;

-- kavsak bazlı pencere metrikleri
CREATE TABLE IF NOT EXISTS traffic.junction_metrics
(
    schema_version String,
    message_id String,
    run_id String,
    scenario_id LowCardinality(String),
    control_mode LowCardinality(String),
    seed Int64,
    junction_id LowCardinality(String),
    tls_id String,
    window_id UInt64,
    window_start_s Float64,
    window_end_s Float64,
    sim_time_s Float64,
    source_window_end_id String,
    source_last_produced_at_utc DateTime64(3, 'UTC'),
    processed_at_utc DateTime64(3, 'UTC'),
    expected_records UInt64,
    received_records UInt64,
    complete Bool,
    active_plan_id LowCardinality(String),
    pending_plan_id Nullable(String),
    avg_vehicle_count Float64,
    avg_queue_length Float64,
    avg_waiting_time_s Nullable(Float64),
    mean_speed_mps Nullable(Float64),
    occupancy_pct Float64
)
ENGINE = ReplacingMergeTree()
ORDER BY (run_id, junction_id, window_id);

-- yaklasım bazlı pencere metrikleri
CREATE TABLE IF NOT EXISTS traffic.approach_metrics
(
    schema_version String,
    message_id String,
    run_id String,
    scenario_id LowCardinality(String),
    control_mode LowCardinality(String),
    seed Int64,
    junction_id LowCardinality(String),
    tls_id String,
    window_id UInt64,
    window_start_s Float64,
    window_end_s Float64,
    sim_time_s Float64,
    processed_at_utc DateTime64(3, 'UTC'),
    approach_id LowCardinality(String),
    avg_vehicle_count Float64,
    avg_queue_length Float64,
    avg_waiting_time_s Nullable(Float64),
    mean_speed_mps Nullable(Float64),
    occupancy_pct Float64
)
ENGINE = ReplacingMergeTree()
ORDER BY (run_id, junction_id, window_id, approach_id);

-- karar servisinin urettigi kontrol komutları
CREATE TABLE IF NOT EXISTS traffic.control_commands
(
    schema_version String,
    message_id String,
    command_id String,
    run_id String,
    scenario_id LowCardinality(String),
    control_mode LowCardinality(String),
    seed Int64,
    junction_id LowCardinality(String),
    tls_id String,
    window_id UInt64,
    sim_time_s Float64,
    source_metric_id String,
    source_last_produced_at_utc DateTime64(3, 'UTC'),
    processed_at_utc DateTime64(3, 'UTC'),
    command_created_at_utc DateTime64(3, 'UTC'),
    action LowCardinality(String),
    current_plan_id LowCardinality(String),
    target_plan_id LowCardinality(String),
    density_level LowCardinality(String),
    reason String
)
ENGINE = ReplacingMergeTree()
ORDER BY (run_id, junction_id, window_id, message_id);

-- gateway tarafından uretilen kontrol olayları
CREATE TABLE IF NOT EXISTS traffic.control_events
(
    schema_version String,
    message_id String,
    run_id String,
    scenario_id LowCardinality(String),
    control_mode LowCardinality(String),
    seed Int64,
    junction_id LowCardinality(String),
    tls_id String,
    window_id UInt64,
    sim_time_s Float64,
    event_type LowCardinality(String),
    command_id Nullable(String),
    source_metric_id Nullable(String),
    previous_plan_id Nullable(String),
    active_plan_id LowCardinality(String),
    target_plan_id Nullable(String),
    pending_plan_id Nullable(String),
    source_last_produced_at_utc Nullable(DateTime64(3, 'UTC')),
    processed_at_utc Nullable(DateTime64(3, 'UTC')),
    command_created_at_utc Nullable(DateTime64(3, 'UTC')),
    event_at_utc DateTime64(3, 'UTC'),
    applied_at_utc Nullable(DateTime64(3, 'UTC')),
    applied_sim_time_s Nullable(Float64),
    reason String
)
ENGINE = ReplacingMergeTree()
ORDER BY (run_id, junction_id, window_id, message_id);

CREATE TABLE IF NOT EXISTS traffic.system_performance
(
    schema_version String,
    message_id String,
    stream_id String,
    batch_id UInt64,
    run_ids Array(String),
    input_records UInt64,
    accepted_records UInt64,
    rejected_records UInt64,
    duplicate_records UInt64,
    completed_windows UInt64,
    incomplete_windows UInt64,
    processing_duration_ms Float64,
    throughput_rps Float64,
    processed_at_utc DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
ORDER BY (stream_id, batch_id);