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
