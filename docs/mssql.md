# Инициализация MSSQL в Docker и создание схемы/таблиц вручную

> В `docker compose up -d` схема и таблицы создаются автоматически one-shot сервисом `integration-init` из скриптов [`db/init/integration/01-init.sql`](../db/init/integration/01-init.sql) и [`db/init/integration/02-processed-messages.sql`](../db/init/integration/02-processed-messages.sql). Этот документ — для ручного создания/проверки.

## 1. Подключение к контейнеру (опционально)

Если нужно войти внутрь контейнера MSSQL:

```bash
docker exec -it integration-db bash
```

Проверка подключения через sqlcmd:

```bash
/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P IntegrationPass123! -C
```

## 2. Подключение к MSSQL через DBeaver

Открыть Database → New Connection → SQL Server

Заполнить параметры:

- Host: `localhost`
- Port: `1433`
- User: `sa`
- Password: `IntegrationPass123!`

В настройках драйвера:

- SSL → Trust server certificate = true

Нажать Test Connection, затем Connect.

## 3. Создание базы, схемы и таблиц (единый SQL‑блок)

Важно: команды ниже можно выполнять целиком одним запуском в DBeaver.
Команд GO нет — DBeaver их не поддерживает.

```sql
------------------------------------------------------------
-- Создание базы, если её нет
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = 'integration')
BEGIN
    CREATE DATABASE integration;
END;

------------------------------------------------------------
-- Переключение в базу
------------------------------------------------------------
USE integration;

------------------------------------------------------------
-- Создание схем prime и cdc, если их нет
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'prime')
BEGIN
    EXEC('CREATE SCHEMA prime');
END;

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'cdc')
BEGIN
    EXEC('CREATE SCHEMA cdc');
END;

------------------------------------------------------------
-- Таблицы домена Prime (ID приходят из PostgreSQL через CDC,
-- поэтому BIGINT NOT NULL без IDENTITY)
------------------------------------------------------------
IF OBJECT_ID('prime.contracts', 'U') IS NULL
CREATE TABLE prime.contracts (
    contract_id BIGINT NOT NULL PRIMARY KEY,
    product_code NVARCHAR(MAX) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('prime.accounts', 'U') IS NULL
CREATE TABLE prime.accounts (
    account_id BIGINT NOT NULL PRIMARY KEY,
    contract_id BIGINT NOT NULL,
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_accounts_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_accounts_contract_id' AND object_id = OBJECT_ID('prime.accounts'))
    CREATE INDEX idx_accounts_contract_id ON prime.accounts(contract_id);

IF OBJECT_ID('prime.payments', 'U') IS NULL
CREATE TABLE prime.payments (
    payment_id BIGINT NOT NULL PRIMARY KEY,
    account_id BIGINT NOT NULL,
    external_ref NVARCHAR(255),
    amount DECIMAL(18,2) NOT NULL,
    received_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_payments_accounts
        FOREIGN KEY (account_id) REFERENCES prime.accounts(account_id)
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_payments_account_id' AND object_id = OBJECT_ID('prime.payments'))
    CREATE INDEX idx_payments_account_id ON prime.payments(account_id);

------------------------------------------------------------
-- Дедупликация Kafka-сообщений (KafkaDbSinkRouter)
------------------------------------------------------------
IF OBJECT_ID('cdc.processed_messages', 'U') IS NULL
CREATE TABLE cdc.processed_messages (
    topic NVARCHAR(255) NOT NULL,
    partition_id INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    processed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_cdc_processed_messages PRIMARY KEY (topic, partition_id, kafka_offset)
);

------------------------------------------------------------
-- Создание логина и пользователя cdc_user
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.server_principals WHERE name = 'cdc_user')
BEGIN
    CREATE LOGIN cdc_user WITH PASSWORD = 'CdcUserPass123!';
END;

USE integration;

IF NOT EXISTS (SELECT * FROM sys.database_principals WHERE name = 'cdc_user')
BEGIN
    CREATE USER cdc_user FOR LOGIN cdc_user;
END;

ALTER ROLE db_owner ADD MEMBER cdc_user;

------------------------------------------------------------
-- Проверка
------------------------------------------------------------
SELECT name FROM sys.databases;
SELECT name FROM sys.schemas;
SELECT name FROM sys.tables;
```
