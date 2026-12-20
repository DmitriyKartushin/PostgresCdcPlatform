-- Deduplication table for AggregateEventPublisher.
-- Хранит позиции (topic, partition, offset) уже обработанных Kafka-сообщений.
CREATE SCHEMA IF NOT EXISTS cdc;

CREATE TABLE IF NOT EXISTS cdc.processed_messages (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topic, partition_id, kafka_offset)
);

-- Сервис AggregateEventPublisher пишет в таблицу от имени prime_user.
GRANT USAGE ON SCHEMA cdc TO prime_user;
GRANT SELECT, INSERT, UPDATE ON cdc.processed_messages TO prime_user;

-- cdc_reader получает только чтение (для диагностики).
GRANT USAGE ON SCHEMA cdc TO cdc_reader;
GRANT SELECT ON cdc.processed_messages TO cdc_reader;
