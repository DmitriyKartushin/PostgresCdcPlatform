------------------------------------------------------------
-- 0. CREATE DATABASE
------------------------------------------------------------
IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = 'integration')
BEGIN
    CREATE DATABASE integration;
END
GO

------------------------------------------------------------
-- 1. CREATE USER
------------------------------------------------------------
USE master;
GO

IF NOT EXISTS (SELECT * FROM sys.server_principals WHERE name = 'cdc_user')
BEGIN
    CREATE LOGIN cdc_user WITH PASSWORD = 'CdcUserPass123!';
END
GO

USE integration;
GO

IF NOT EXISTS (SELECT * FROM sys.database_principals WHERE name = 'cdc_user')
BEGIN
    CREATE USER cdc_user FOR LOGIN cdc_user;
END
GO

ALTER ROLE db_owner ADD MEMBER cdc_user;
GO

------------------------------------------------------------
-- 2. CREATE SCHEMA prime
------------------------------------------------------------
USE integration;
GO

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'prime')
    EXEC('CREATE SCHEMA prime');
GO

------------------------------------------------------------
-- 3. TABLES (1:1 with Postgres)
------------------------------------------------------------

-------------------------
-- prime.contracts
-------------------------
CREATE TABLE prime.contracts (
    contract_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product_code NVARCHAR(MAX) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

-------------------------
-- prime.contract_statuses
-------------------------
CREATE TABLE prime.contract_statuses (
    status_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    contract_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL,
    changed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_contract_statuses_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);

CREATE INDEX idx_contract_statuses_contract_id
    ON prime.contract_statuses(contract_id);

-------------------------
-- prime.participants
-------------------------
CREATE TABLE prime.participants (
    participant_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    full_name NVARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

-------------------------
-- prime.beneficiaries
-------------------------
CREATE TABLE prime.beneficiaries (
    beneficiary_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    participant_id BIGINT NOT NULL,
    relation_type VARCHAR(100) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_beneficiaries_participants
        FOREIGN KEY (participant_id) REFERENCES prime.participants(participant_id)
);

CREATE INDEX idx_beneficiaries_participant_id
    ON prime.beneficiaries(participant_id);

-------------------------
-- prime.accounts
-------------------------
CREATE TABLE prime.accounts (
    account_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    contract_id BIGINT NOT NULL,
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_accounts_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);

CREATE INDEX idx_accounts_contract_id
    ON prime.accounts(contract_id);

-------------------------
-- prime.account_balances
-------------------------
CREATE TABLE prime.account_balances (
    balance_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    account_id BIGINT NOT NULL,
    amount DECIMAL(18,2) NOT NULL DEFAULT 0,
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_account_balances_accounts
        FOREIGN KEY (account_id) REFERENCES prime.accounts(account_id)
);

CREATE INDEX idx_account_balances_account_id
    ON prime.account_balances(account_id);

-------------------------
-- prime.operations
-------------------------
CREATE TABLE prime.operations (
    operation_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    contract_id BIGINT,
    operation_type VARCHAR(100) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_operations_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);

CREATE INDEX idx_operations_contract_id
    ON prime.operations(contract_id);

-------------------------
-- prime.operation_items
-------------------------
CREATE TABLE prime.operation_items (
    item_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    operation_id BIGINT NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    metadata NVARCHAR(MAX),
    CONSTRAINT FK_prime_operation_items_operations
        FOREIGN KEY (operation_id) REFERENCES prime.operations(operation_id)
);

CREATE INDEX idx_operation_items_operation_id
    ON prime.operation_items(operation_id);

-------------------------
-- prime.payments
-------------------------
CREATE TABLE prime.payments (
    payment_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    external_ref NVARCHAR(255),
    amount DECIMAL(18,2) NOT NULL,
    operation_id BIGINT,
    received_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_payments_operations
        FOREIGN KEY (operation_id) REFERENCES prime.operations(operation_id)
);

CREATE INDEX idx_payments_operation_id
    ON prime.payments(operation_id);

-------------------------
-- prime.payment_statuses
-------------------------
CREATE TABLE prime.payment_statuses (
    status_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    payment_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL,
    changed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_payment_statuses_payments
        FOREIGN KEY (payment_id) REFERENCES prime.payments(payment_id)
);

CREATE INDEX idx_payment_statuses_payment_id
    ON prime.payment_statuses(payment_id);

-------------------------
-- prime.requests
-------------------------
CREATE TABLE prime.requests (
    request_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    contract_id BIGINT NOT NULL,
    request_type VARCHAR(100) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_requests_contracts
        FOREIGN KEY (contract_id) REFERENCES prime.contracts(contract_id)
);

CREATE INDEX idx_requests_contract_id
    ON prime.requests(contract_id);

-------------------------
-- prime.request_statuses
-------------------------
CREATE TABLE prime.request_statuses (
    status_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    request_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL,
    changed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_prime_request_statuses_requests
        FOREIGN KEY (request_id) REFERENCES prime.requests(request_id)
);

CREATE INDEX idx_request_statuses_request_id
    ON prime.request_statuses(request_id);

------------------------------------------------------------
-- 4. CDC SYNC TABLE
------------------------------------------------------------
CREATE TABLE dbo.cdc_sync (
    id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product VARCHAR(20) NOT NULL,
    entity VARCHAR(100) NOT NULL,
    entity_key NVARCHAR(500) NOT NULL,
    operation VARCHAR(10) NOT NULL,
    processed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    kafka_offset BIGINT,
    kafka_partition INT
);

CREATE INDEX idx_cdc_sync_product ON dbo.cdc_sync(product);
CREATE INDEX idx_cdc_sync_entity ON dbo.cdc_sync(entity, entity_key);
