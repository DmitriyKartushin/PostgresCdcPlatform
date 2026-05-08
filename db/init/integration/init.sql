-- Integration Database Schema
-- Unified schema for all domains: prime, flex, legacy

-- ============================================
-- Contracts (unified)
-- ============================================

CREATE TABLE contracts (
    contract_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product VARCHAR(20) NOT NULL, -- 'prime', 'flex', 'legacy'
    product_code VARCHAR(50) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE INDEX idx_contracts_product ON contracts(product);
CREATE INDEX idx_contracts_participant ON contracts(participant_id);

-- ============================================
-- Participants (unified)
-- ============================================

CREATE TABLE participants (
    participant_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product VARCHAR(20) NOT NULL,
    full_name NVARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE INDEX idx_participants_product ON participants(product);

-- ============================================
-- Accounts (unified)
-- ============================================

CREATE TABLE accounts (
    account_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product VARCHAR(20) NOT NULL,
    contract_id BIGINT NOT NULL,
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_accounts_contracts FOREIGN KEY (contract_id) REFERENCES contracts(contract_id)
);

CREATE INDEX idx_accounts_product ON accounts(product);
CREATE INDEX idx_accounts_contract ON accounts(contract_id);

-- ============================================
-- Operations (unified)
-- ============================================

CREATE TABLE operations (
    operation_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product VARCHAR(20) NOT NULL,
    contract_id BIGINT,
    operation_type VARCHAR(100) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_operations_contracts FOREIGN KEY (contract_id) REFERENCES contracts(contract_id)
);

CREATE INDEX idx_operations_product ON operations(product);
CREATE INDEX idx_operations_contract ON operations(contract_id);

-- ============================================
-- Payments (unified)
-- ============================================

CREATE TABLE payments (
    payment_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product VARCHAR(20) NOT NULL,
    external_ref NVARCHAR(255),
    amount DECIMAL(18,2) NOT NULL,
    operation_id BIGINT,
    received_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_payments_operations FOREIGN KEY (operation_id) REFERENCES operations(operation_id)
);

CREATE INDEX idx_payments_product ON payments(product);
CREATE INDEX idx_payments_operation ON payments(operation_id);

-- ============================================
-- Requests (unified)
-- ============================================

CREATE TABLE requests (
    request_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product VARCHAR(20) NOT NULL,
    contract_id BIGINT NOT NULL,
    request_type VARCHAR(100) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_requests_contracts FOREIGN KEY (contract_id) REFERENCES contracts(contract_id)
);

CREATE INDEX idx_requests_product ON requests(product);
CREATE INDEX idx_requests_contract ON requests(contract_id);

-- ============================================
-- CDC Sync Tracking
-- ============================================

CREATE TABLE cdc_sync (
    id BIGINT IDENTITY(1,1) PRIMARY KEY,
    product VARCHAR(20) NOT NULL,
    entity VARCHAR(100) NOT NULL,
    entity_key NVARCHAR(500) NOT NULL,
    operation VARCHAR(10) NOT NULL, -- INSERT, UPDATE, DELETE
    processed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    kafka_offset BIGINT,
    kafka_partition INT
);

CREATE INDEX idx_cdc_sync_product ON cdc_sync(product);
CREATE INDEX idx_cdc_sync_entity ON cdc_sync(entity, entity_key);
