-- Init script for Prime domain
-- Simplified schema: contracts → accounts → payments
-- Idempotent: can be applied repeatedly (on every `docker compose up` via prime-init).

CREATE SCHEMA IF NOT EXISTS prime;

-- ============================================
-- Contracts
-- ============================================

CREATE TABLE IF NOT EXISTS prime.contracts (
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

CREATE TABLE IF NOT EXISTS prime.accounts (
    account_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES prime.contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_accounts_contract_id ON prime.accounts(contract_id);

-- ============================================
-- Payments
-- ============================================

CREATE TABLE IF NOT EXISTS prime.payments (
    payment_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES prime.accounts(account_id),
    external_ref VARCHAR(255),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_payments_account_id ON prime.payments(account_id);

-- ============================================
-- CDC Publication
-- ============================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'prime_pub') THEN
        EXECUTE 'CREATE PUBLICATION prime_pub FOR TABLE prime.contracts, prime.accounts, prime.payments';
    END IF;
END
$$;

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

-- prime_user — владелец данных домена (подключение и запись).
GRANT CONNECT ON DATABASE prime_db TO prime_user;
GRANT USAGE, CREATE ON SCHEMA prime TO prime_user;
GRANT ALL ON ALL TABLES IN SCHEMA prime TO prime_user;
GRANT ALL ON ALL SEQUENCES IN SCHEMA prime TO prime_user;

-- DEFAULT PRIVILEGES for future objects
ALTER DEFAULT PRIVILEGES IN SCHEMA prime GRANT ALL ON TABLES TO prime_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA prime GRANT ALL ON SEQUENCES TO prime_user;

-- cdc_reader получает только SELECT (гранты выдаются в 02-cdc-user.sql).
