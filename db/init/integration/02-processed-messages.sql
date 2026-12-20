-- Deduplication table for KafkaDbSinkRouter.
-- Хранит позиции (topic, partition, offset) уже обработанных Kafka-сообщений.
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'cdc')
    EXEC('CREATE SCHEMA cdc');
GO

IF OBJECT_ID('cdc.processed_messages', 'U') IS NULL
CREATE TABLE cdc.processed_messages (
    topic NVARCHAR(255) NOT NULL,
    partition_id INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    processed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_cdc_processed_messages PRIMARY KEY (topic, partition_id, kafka_offset)
);
GO
