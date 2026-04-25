-- ========================================
-- 作业基础配置
-- ========================================
SET 'pipeline.name' = 'mysql-cdc-to-kafka';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';

-- ========================================
-- Checkpoint 容错配置
-- ========================================
SET 'execution.checkpointing.interval' = '30s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.min-pause' = '10s';
SET 'execution.checkpointing.timeout' = '10min';
SET 'state.checkpoints.num-retained' = '3';

-- ========================================
-- 状态后端配置
-- ========================================
SET 'state.backend.type' = 'hashmap';

-- ========================================
-- MySQL CDC Source表
-- ========================================
CREATE TABLE mysql_source (
    id INT,
    name STRING,
    age INT,
    email STRING,
    update_time TIMESTAMP(3),
    WATERMARK FOR update_time AS update_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = '<MYSQL_HOST>',
    'port' = '3306',
    'username' = '<MYSQL_USER>',
    'password' = '<MYSQL_PASSWORD>',
    'database-name' = '<MYSQL_DATABASE>',
    'table-name' = '<MYSQL_TABLE>',
    'server-time-zone' = 'Asia/Shanghai',
    'scan.startup.mode' = 'initial',
    'scan.incremental.snapshot.enabled' = 'true'
);

-- ========================================
-- Kafka Sink表
-- ========================================
CREATE TABLE kafka_sink (
    id INT,
    name STRING,
    age INT,
    email STRING,
    op_type STRING,
    update_time TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = '<KAFKA_TOPIC>',
    'properties.bootstrap.servers' = '<KAFKA_BOOTSTRAP_SERVERS>',
    'format' = 'debezium-json',
    'debezium-json.schema-include' = 'true',
    'sink.delivery-guarantee' = 'at-least-once'
);

-- ========================================
-- 业务逻辑：MySQL CDC → Kafka
-- ========================================
INSERT INTO kafka_sink
SELECT
    id,
    name,
    age,
    email,
    CASE
        WHEN update_time IS NOT NULL THEN 'update'
        ELSE 'insert'
    END AS op_type,
    update_time
FROM mysql_source;