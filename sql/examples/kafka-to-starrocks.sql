-- ========================================
-- 作业基础配置
-- ========================================
SET 'pipeline.name' = 'kafka-to-starrocks';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';

-- ========================================
-- Checkpoint 容错配置
-- ========================================
SET 'execution.checkpointing.interval' = '30s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.min-pause' = '10s';
SET 'execution.checkpointing.timeout' = '10min';
SET 'execution.checkpointing.unaligned.enabled' = 'true';

-- ========================================
-- 状态后端配置
-- ========================================
SET 'state.backend.type' = 'hashmap';

-- ========================================
-- Kafka Source表
-- ========================================
CREATE TABLE kafka_source (
    id STRING,
    name STRING,
    value DOUBLE,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '<KAFKA_TOPIC>',
    'properties.bootstrap.servers' = '<KAFKA_BOOTSTRAP_SERVERS>',
    'properties.group.id' = 'kafka-source-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- ========================================
-- StarRocks Sink表（主键表，支持upsert）
-- ========================================
CREATE TABLE starrocks_sink (
    event_time TIMESTAMP(3),
    id STRING,
    name STRING,
    value DOUBLE,
    PRIMARY KEY(event_time, id) NOT ENFORCED
) WITH (
    'connector' = 'starrocks',
    'table-name' = '<STARROCKS_TABLE>',
    'jdbc-url' = 'jdbc:mysql://<STARROCKS_FE_HOST>:9030',
    'load-url' = '<STARROCKS_FE_HOST>:8030',
    'database-name' = '<STARROCKS_DATABASE>',
    'username' = '<STARROCKS_USER>',
    'password' = '<STARROCKS_PASSWORD>',
    'sink.properties.strict_mode' = 'true',
    'sink.batch.size' = '10000',
    'sink.batch.max-wait-ms' = '30000',
    'sink.max-retries' = '3'
);

-- ========================================
-- 业务逻辑：Kafka → StarRocks
-- ========================================
BEGIN STATEMENT SET;
INSERT INTO starrocks_sink
SELECT
    event_time,
    id,
    name,
    value
FROM kafka_source;
END;