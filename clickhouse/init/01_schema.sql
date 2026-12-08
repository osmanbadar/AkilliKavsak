CREATE DATABASE IF NOT EXISTS traffic;

-- ========== traffic.raw ==========
CREATE TABLE IF NOT EXISTS traffic.raw
(
    run_id          LowCardinality(String),
    seq             UInt64,
    sim_time        Float64,
    produced_at     Float64,
    tls_id          LowCardinality(String),
    approach        LowCardinality(String),
    approach_group  LowCardinality(String),
    lane_id         String,
    queue           UInt16,
    waiting_time    Float32,
    mean_speed      Nullable(Float32),
    occupancy       Float32,
    veh_count       UInt16,
    current_program LowCardinality(String),
    ingested_at     DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, sim_time, lane_id);

CREATE TABLE IF NOT EXISTS traffic.raw_queue
(
    run_id String, seq UInt64, sim_time Float64, produced_at Float64,
    tls_id String, approach String, approach_group String, lane_id String,
    queue UInt16, waiting_time Float32, mean_speed Nullable(Float32),
    occupancy Float32, veh_count UInt16, current_program String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092',
         kafka_topic_list = 'traffic.raw',
         kafka_group_name = 'clickhouse_raw',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.raw_mv TO traffic.raw AS
SELECT * FROM traffic.raw_queue;