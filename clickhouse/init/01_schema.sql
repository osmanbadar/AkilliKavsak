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
-- ========== traffic.metrics ==========
CREATE TABLE IF NOT EXISTS traffic.metrics
(
    run_id LowCardinality(String), tls_id LowCardinality(String), approach_group LowCardinality(String),
    window_start Float64, window_end Float64,
    avg_queue Float32, max_queue UInt16, avg_wait Float32, avg_speed Nullable(Float32),
    avg_occupancy Float32, records UInt32, max_produced_at Float64,
    ingested_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, approach_group, window_end);

CREATE TABLE IF NOT EXISTS traffic.metrics_queue
(
    run_id String, tls_id String, approach_group String,
    window_start Float64, window_end Float64,
    avg_queue Float32, max_queue UInt16, avg_wait Float32, avg_speed Nullable(Float32),
    avg_occupancy Float32, records UInt32, max_produced_at Float64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092', kafka_topic_list = 'traffic.metrics',
         kafka_group_name = 'clickhouse_metrics', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.metrics_mv TO traffic.metrics AS
SELECT * FROM traffic.metrics_queue;

-- ========== system.stats ==========
CREATE TABLE IF NOT EXISTS traffic.stats
(
    run_id LowCardinality(String), batch_id UInt64, num_input_rows UInt64,
    input_rows_per_second Float64, processed_rows_per_second Float64,
    batch_duration_ms UInt64, recorded_at Float64,
    ingested_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, batch_id);

CREATE TABLE IF NOT EXISTS traffic.stats_queue
(
    run_id String, batch_id UInt64, num_input_rows UInt64, input_rows_per_second Float64,
    processed_rows_per_second Float64, batch_duration_ms UInt64, recorded_at Float64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092', kafka_topic_list = 'system.stats',
         kafka_group_name = 'clickhouse_stats', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.stats_mv TO traffic.stats AS
SELECT * FROM traffic.stats_queue;
-- ========== signal.commands ==========
CREATE TABLE IF NOT EXISTS traffic.commands
(
    command_id String, run_id LowCardinality(String), tls_id LowCardinality(String),
    program_id LowCardinality(String), previous_program LowCardinality(String),
    approach_group LowCardinality(String), level LowCardinality(String), reason String,
    avg_queue Float32, avg_occupancy Float32, window_end Float64,
    max_produced_at Float64, decided_at Float64,
    ingested_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, decided_at);

CREATE TABLE IF NOT EXISTS traffic.commands_queue
(
    command_id String, run_id String, tls_id String, program_id String, previous_program String,
    approach_group String, level String, reason String, avg_queue Float32, avg_occupancy Float32,
    window_end Float64, max_produced_at Float64, decided_at Float64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092', kafka_topic_list = 'signal.commands',
         kafka_group_name = 'clickhouse_commands', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.commands_mv TO traffic.commands AS
SELECT * FROM traffic.commands_queue;

-- ========== signal.applied ==========
CREATE TABLE IF NOT EXISTS traffic.applied
(
    command_id String, run_id LowCardinality(String), tls_id LowCardinality(String),
    program_id LowCardinality(String), previous_program LowCardinality(String),
    status LowCardinality(String), max_produced_at Float64, decided_at Float64,
    applied_at Float64, sim_time Float64,
    ingested_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, applied_at);

CREATE TABLE IF NOT EXISTS traffic.applied_queue
(
    command_id String, run_id String, tls_id String, program_id String, previous_program String,
    status String, max_produced_at Float64, decided_at Float64, applied_at Float64, sim_time Float64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092', kafka_topic_list = 'signal.applied',
         kafka_group_name = 'clickhouse_applied', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.applied_mv TO traffic.applied AS
SELECT * FROM traffic.applied_queue;
-- ========== Analiz görünümleri ==========
-- Uçtan uca gecikme: son ham verinin üretilmesinden kararın SUMO'da uygulanmasına (ms)
CREATE VIEW IF NOT EXISTS traffic.v_latency AS
SELECT run_id, tls_id, command_id, program_id, status, sim_time,
       (applied_at - max_produced_at) * 1000 AS e2e_ms,
       (decided_at - max_produced_at) * 1000 AS analysis_ms,
       (applied_at - decided_at)      * 1000 AS apply_ms
FROM traffic.applied;

-- Süreklilik: seq numaralarında boşluk var mı (kayıp mesaj oranı)
CREATE VIEW IF NOT EXISTS traffic.v_continuity AS
SELECT run_id,
       count()                       AS received,
       max(seq) - min(seq) + 1       AS expected,
       expected - received           AS missing,
       round(100 * received / expected, 2) AS continuity_pct
FROM (SELECT DISTINCT run_id, seq FROM traffic.raw)
GROUP BY run_id;