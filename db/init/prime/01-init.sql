-- Init script for Prime domain
-- Simplified schema: contracts → accounts → payments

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

-- ============================================
-- Payments
-- ============================================

CREATE TABLE prime.payments (
    payment_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES prime.accounts(account_id),
    external_ref VARCHAR(255),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_payments_account_id ON prime.payments(account_id);

-- ============================================
-- CDC Publication
-- ============================================

CREATE PUBLICATION prime_pub FOR TABLE
    prime.contracts,
    prime.accounts,
    prime.payments;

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
