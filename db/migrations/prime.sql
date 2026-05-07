-- Migration for Prime domain (initial schema)
-- Run against prime_db

BEGIN;

-- Contracts
CREATE TABLE IF NOT EXISTS contracts (
    contract_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    product_code VARCHAR(50) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS contract_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES contracts(contract_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_contract_statuses_contract_id ON contract_statuses(contract_id);

-- Participants
CREATE TABLE IF NOT EXISTS participants (
    participant_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    full_name VARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS beneficiaries (
    beneficiary_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    participant_id BIGINT NOT NULL REFERENCES participants(participant_id),
    relation_type VARCHAR(100) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_beneficiaries_participant_id ON beneficiaries(participant_id);

-- Accounts
CREATE TABLE IF NOT EXISTS accounts (
    account_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_accounts_contract_id ON accounts(contract_id);

CREATE TABLE IF NOT EXISTS account_balances (
    balance_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES accounts(account_id),
    amount NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_account_balances_account_id ON account_balances(account_id);

-- Operations
CREATE TABLE IF NOT EXISTS operations (
    operation_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT,
    operation_type VARCHAR(100) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_operations_contract_id ON operations(contract_id);

CREATE TABLE IF NOT EXISTS operation_items (
    item_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    operation_id BIGINT NOT NULL REFERENCES operations(operation_id),
    amount NUMERIC(18, 2) NOT NULL,
    metadata JSONB
);

CREATE INDEX IF NOT EXISTS idx_operation_items_operation_id ON operation_items(operation_id);

-- Payments
CREATE TABLE IF NOT EXISTS payments (
    payment_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    external_ref VARCHAR(255),
    amount NUMERIC(18, 2) NOT NULL,
    operation_id BIGINT REFERENCES operations(operation_id),
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_payments_operation_id ON payments(operation_id);

CREATE TABLE IF NOT EXISTS payment_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    payment_id BIGINT NOT NULL REFERENCES payments(payment_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_payment_statuses_payment_id ON payment_statuses(payment_id);

-- Requests
CREATE TABLE IF NOT EXISTS requests (
    request_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES contracts(contract_id),
    request_type VARCHAR(100) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_requests_contract_id ON requests(contract_id);

CREATE TABLE IF NOT EXISTS request_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    request_id BIGINT NOT NULL REFERENCES requests(request_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_request_statuses_request_id ON request_statuses(request_id);

COMMIT;
