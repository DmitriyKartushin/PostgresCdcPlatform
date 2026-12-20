-- Deduplication table for KafkaDbSinkRouter (Provider=Postgres).
-- Хранит позиции (topic, partition, offset) уже обработанных Kafka-сообщений.
CREATE SCHEMA IF NOT EXISTS cdc;

CREATE TABLE IF NOT EXISTS cdc.processed_messages (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topic, partition_id, kafka_offset)
);
