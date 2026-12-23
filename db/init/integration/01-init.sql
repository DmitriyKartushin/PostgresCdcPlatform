-- 0. CREATE DATABASE (executed in master context by entrypoint)
-- Note: Database creation is handled by entrypoint script

------------------------------------------------------------
-- 1. CREATE USER (executed in master context)
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.server_principals WHERE name = 'cdc_user')
BEGIN
    CREATE LOGIN cdc_user WITH PASSWORD = 'CdcUserPass123!';
END
GO

------------------------------------------------------------
-- 2. CREATE SCHEMA AND USER IN INTEGRATION DB
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.database_principals WHERE name = 'cdc_user')
BEGIN
    CREATE USER cdc_user FOR LOGIN cdc_user;
END
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.database_role_members drm
    JOIN sys.database_principals r ON r.principal_id = drm.role_principal_id
    JOIN sys.database_principals m ON m.principal_id = drm.member_principal_id
    WHERE r.name = 'db_owner' AND m.name = 'cdc_user'
)
BEGIN
    ALTER ROLE db_owner ADD MEMBER cdc_user;
END
GO

------------------------------------------------------------
-- 3. CREATE SCHEMA prime
------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'prime')
    EXEC('CREATE SCHEMA prime');
GO

------------------------------------------------------------
-- 4. TABLES
-- ВАЖНО: Все PRIMARY KEY — BIGINT NOT NULL (без IDENTITY).
-- Source of truth — PostgreSQL. ID генерируются в PG и приходят через CDC.
-- IDENTITY в MSSQL привело бы к рассинхронизации ID между базами.
------------------------------------------------------------

-------------------------
-- prime.contracts
-------------------------
IF OBJECT_ID('prime.contracts', 'U') IS NULL
CREATE TABLE prime.contracts (
    contract_id BIGINT NOT NULL PRIMARY KEY,
    product_code NVARCHAR(MAX) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

-------------------------
-- prime.accounts
-------------------------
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
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_accounts_contract_id' AND object_id = OBJECT_ID('prime.accounts'))
    CREATE INDEX idx_accounts_contract_id ON prime.accounts(contract_id);
GO

-------------------------
-- prime.payments
-------------------------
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
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_payments_account_id' AND object_id = OBJECT_ID('prime.payments'))
    CREATE INDEX idx_payments_account_id ON prime.payments(account_id);
GO

------------------------------------------------------------
-- prime.outbox — транзакционный outbox (событие пишется в одной
-- транзакции с изменением Integration DB, публикуется OutboxPublisher
-- в топик prime.synced).
------------------------------------------------------------
IF OBJECT_ID('prime.outbox', 'U') IS NULL
CREATE TABLE prime.outbox (
    outbox_id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    source_topic NVARCHAR(255) NOT NULL,
    source_partition INT NOT NULL,
    source_offset BIGINT NOT NULL,
    aggregate_type NVARCHAR(100) NOT NULL,
    aggregate_id NVARCHAR(255) NOT NULL,
    event_type NVARCHAR(20) NOT NULL,
    source_entity NVARCHAR(100) NOT NULL,
    payload NVARCHAR(MAX) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    attempts INT NOT NULL DEFAULT 0,
    next_attempt_at DATETIME2 NULL,
    processed_at DATETIME2 NULL,
    dead_at DATETIME2 NULL,
    last_error NVARCHAR(MAX) NULL
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ux_outbox_source' AND object_id = OBJECT_ID('prime.outbox'))
    CREATE UNIQUE INDEX ux_outbox_source ON prime.outbox(source_topic, source_partition, source_offset);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_outbox_pending' AND object_id = OBJECT_ID('prime.outbox'))
    CREATE INDEX ix_outbox_pending ON prime.outbox(processed_at, dead_at, next_attempt_at) INCLUDE (attempts, outbox_id);
GO
