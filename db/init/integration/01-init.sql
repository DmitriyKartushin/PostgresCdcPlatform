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
-- prime.contract_statuses
-------------------------
IF OBJECT_ID('prime.contract_statuses', 'U') IS NULL
CREATE TABLE prime.contract_statuses (
    status_id BIGINT NOT NULL PRIMARY KEY,
    contract_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL,
    changed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_contract_statuses_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_contract_statuses_contract_id' AND object_id = OBJECT_ID('prime.contract_statuses'))
    CREATE INDEX idx_contract_statuses_contract_id ON prime.contract_statuses(contract_id);
GO

-------------------------
-- prime.participants
-------------------------
IF OBJECT_ID('prime.participants', 'U') IS NULL
CREATE TABLE prime.participants (
    participant_id BIGINT NOT NULL PRIMARY KEY,
    full_name NVARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

-------------------------
-- prime.beneficiaries
-------------------------
IF OBJECT_ID('prime.beneficiaries', 'U') IS NULL
CREATE TABLE prime.beneficiaries (
    beneficiary_id BIGINT NOT NULL PRIMARY KEY,
    participant_id BIGINT NOT NULL,
    relation_type VARCHAR(100) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_beneficiaries_participants
        FOREIGN KEY (participant_id) REFERENCES prime.participants(participant_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_beneficiaries_participant_id' AND object_id = OBJECT_ID('prime.beneficiaries'))
    CREATE INDEX idx_beneficiaries_participant_id ON prime.beneficiaries(participant_id);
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
-- prime.account_balances
-------------------------
IF OBJECT_ID('prime.account_balances', 'U') IS NULL
CREATE TABLE prime.account_balances (
    balance_id BIGINT NOT NULL PRIMARY KEY,
    account_id BIGINT NOT NULL,
    amount DECIMAL(18,2) NOT NULL DEFAULT 0,
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_account_balances_accounts
        FOREIGN KEY (account_id) REFERENCES prime.accounts(account_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_account_balances_account_id' AND object_id = OBJECT_ID('prime.account_balances'))
    CREATE INDEX idx_account_balances_account_id ON prime.account_balances(account_id);
GO

-------------------------
-- prime.operations
-------------------------
IF OBJECT_ID('prime.operations', 'U') IS NULL
CREATE TABLE prime.operations (
    operation_id BIGINT NOT NULL PRIMARY KEY,
    contract_id BIGINT,
    operation_type VARCHAR(100) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_operations_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_operations_contract_id' AND object_id = OBJECT_ID('prime.operations'))
    CREATE INDEX idx_operations_contract_id ON prime.operations(contract_id);
GO

-------------------------
-- prime.operation_items
-------------------------
IF OBJECT_ID('prime.operation_items', 'U') IS NULL
CREATE TABLE prime.operation_items (
    item_id BIGINT NOT NULL PRIMARY KEY,
    operation_id BIGINT NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    metadata NVARCHAR(MAX),
    CONSTRAINT FK_prime_operation_items_operations
        FOREIGN KEY (operation_id) REFERENCES prime.operations(operation_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_operation_items_operation_id' AND object_id = OBJECT_ID('prime.operation_items'))
    CREATE INDEX idx_operation_items_operation_id ON prime.operation_items(operation_id);
GO

-------------------------
-- prime.payments
-------------------------
IF OBJECT_ID('prime.payments', 'U') IS NULL
CREATE TABLE prime.payments (
    payment_id BIGINT NOT NULL PRIMARY KEY,
    external_ref NVARCHAR(255),
    amount DECIMAL(18,2) NOT NULL,
    operation_id BIGINT,
    received_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_payments_operations
        FOREIGN KEY (operation_id) REFERENCES prime.operations(operation_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_payments_operation_id' AND object_id = OBJECT_ID('prime.payments'))
    CREATE INDEX idx_payments_operation_id ON prime.payments(operation_id);
GO

-------------------------
-- prime.payment_statuses
-------------------------
IF OBJECT_ID('prime.payment_statuses', 'U') IS NULL
CREATE TABLE prime.payment_statuses (
    status_id BIGINT NOT NULL PRIMARY KEY,
    payment_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL,
    changed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_payment_statuses_payments
        FOREIGN KEY (payment_id) REFERENCES prime.payments(payment_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_payment_statuses_payment_id' AND object_id = OBJECT_ID('prime.payment_statuses'))
    CREATE INDEX idx_payment_statuses_payment_id ON prime.payment_statuses(payment_id);
GO

-------------------------
-- prime.requests
-------------------------
IF OBJECT_ID('prime.requests', 'U') IS NULL
CREATE TABLE prime.requests (
    request_id BIGINT NOT NULL PRIMARY KEY,
    contract_id BIGINT NOT NULL,
    request_type VARCHAR(100) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_requests_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_requests_contract_id' AND object_id = OBJECT_ID('prime.requests'))
    CREATE INDEX idx_requests_contract_id ON prime.requests(contract_id);
GO

-------------------------
-- prime.request_statuses
-------------------------
IF OBJECT_ID('prime.request_statuses', 'U') IS NULL
CREATE TABLE prime.request_statuses (
    status_id BIGINT NOT NULL PRIMARY KEY,
    request_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL,
    changed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_request_statuses_requests
        FOREIGN KEY (request_id) REFERENCES prime.requests(request_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_request_statuses_request_id' AND object_id = OBJECT_ID('prime.request_statuses'))
    CREATE INDEX idx_request_statuses_request_id ON prime.request_statuses(request_id);
GO
