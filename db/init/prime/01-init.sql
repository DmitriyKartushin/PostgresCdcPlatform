-- Init script for Prime domain
-- Prime: Investment product with contracts, participants, accounts, operations, payments, requests

CREATE SCHEMA IF NOT EXISTS prime;

-- ============================================
-- Contracts
-- ============================================

CREATE TABLE prime.contracts (
    contract_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    product_code VARCHAR(50) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE prime.contract_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES prime.contracts(contract_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_contract_statuses_contract_id ON prime.contract_statuses(contract_id);

-- ============================================
-- Participants
-- ============================================

CREATE TABLE prime.participants (
    participant_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    full_name VARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE prime.beneficiaries (
    beneficiary_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    participant_id BIGINT NOT NULL REFERENCES prime.participants(participant_id),
    relation_type VARCHAR(100) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_beneficiaries_participant_id ON prime.beneficiaries(participant_id);

-- ============================================
-- Accounts
-- ============================================

CREATE TABLE prime.accounts (
    account_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES prime.contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_accounts_contract_id ON prime.accounts(contract_id);

CREATE TABLE prime.account_balances (
    balance_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES prime.accounts(account_id),
    amount NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_account_balances_account_id ON prime.account_balances(account_id);

-- ============================================
-- Operations
-- ============================================

CREATE TABLE prime.operations (
    operation_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT,
    operation_type VARCHAR(100) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_operations_contract_id ON prime.operations(contract_id);

CREATE TABLE prime.operation_items (
    item_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    operation_id BIGINT NOT NULL REFERENCES prime.operations(operation_id),
    amount NUMERIC(18, 2) NOT NULL,
    metadata JSONB
);

CREATE INDEX idx_operation_items_operation_id ON prime.operation_items(operation_id);

-- ============================================
-- Payments
-- ============================================

CREATE TABLE prime.payments (
    payment_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    external_ref VARCHAR(255),
    amount NUMERIC(18, 2) NOT NULL,
    operation_id BIGINT REFERENCES prime.operations(operation_id),
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_payments_operation_id ON prime.payments(operation_id);

CREATE TABLE prime.payment_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    payment_id BIGINT NOT NULL REFERENCES prime.payments(payment_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_payment_statuses_payment_id ON prime.payment_statuses(payment_id);

-- ============================================
-- Requests
-- ============================================

CREATE TABLE prime.requests (
    request_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES prime.contracts(contract_id),
    request_type VARCHAR(100) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_requests_contract_id ON prime.requests(contract_id);

CREATE TABLE prime.request_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    request_id BIGINT NOT NULL REFERENCES prime.requests(request_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_request_statuses_request_id ON prime.request_statuses(request_id);

-- ============================================
-- CDC Publication
-- ============================================

CREATE PUBLICATION prime_pub FOR TABLE
    prime.contracts,
    prime.contract_statuses,
    prime.participants,
    prime.beneficiaries,
    prime.accounts,
    prime.account_balances,
    prime.operations,
    prime.operation_items,
    prime.payments,
    prime.payment_statuses,
    prime.requests,
    prime.request_statuses;

-- ============================================
-- CDC Replication Slot (pgoutput)
-- ============================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'prime_slot') THEN
        PERFORM pg_create_logical_replication_slot('prime_slot', 'pgoutput');
    END IF;
END
$$;

-- ============================================
-- Permissions
-- ============================================

-- prime_user is the superuser owner of all objects, no grants needed
-- Grant CONNECT on database to public (optional, for convenience)
GRANT CONNECT ON DATABASE prime_db TO PUBLIC;

-- Grant USAGE on schema prime
GRANT USAGE ON SCHEMA prime TO PUBLIC;

-- Grant ALL on all tables in schema prime
GRANT ALL ON ALL TABLES IN SCHEMA prime TO PUBLIC;

-- Grant ALL on all sequences in schema prime
GRANT ALL ON ALL SEQUENCES IN SCHEMA prime TO PUBLIC;

-- Grant DEFAULT PRIVILEGES for future objects
ALTER DEFAULT PRIVILEGES IN SCHEMA prime GRANT ALL ON TABLES TO PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA prime GRANT ALL ON SEQUENCES TO PUBLIC;

