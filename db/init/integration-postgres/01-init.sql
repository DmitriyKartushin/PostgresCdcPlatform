-- Init script for Integration target database (PostgreSQL, KafkaDbSinkRouter with Provider=Postgres).
-- Idempotent: can be applied repeatedly (on every `docker compose up` via integration-postgres-init).
-- Схема повторяет целевую MSSQL-БД integration (db/init/integration/01-init.sql),
-- но без IDENTITY: источник истины — prime_db, ID приходят через CDC.

CREATE SCHEMA IF NOT EXISTS prime;

-- ============================================
-- Contracts
-- ============================================

CREATE TABLE IF NOT EXISTS prime.contracts (
    contract_id BIGINT PRIMARY KEY,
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
    account_id BIGINT PRIMARY KEY,
    contract_id BIGINT NOT NULL CONSTRAINT fk_prime_accounts_contracts REFERENCES prime.contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_accounts_contract_id ON prime.accounts(contract_id);

-- ============================================
-- Payments
-- ============================================

CREATE TABLE IF NOT EXISTS prime.payments (
    payment_id BIGINT PRIMARY KEY,
    account_id BIGINT NOT NULL CONSTRAINT fk_prime_payments_accounts REFERENCES prime.accounts(account_id),
    external_ref VARCHAR(255),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_payments_account_id ON prime.payments(account_id);

-- ============================================
-- Outbox (транзакционная публикация в prime.synced)
-- ============================================

CREATE TABLE IF NOT EXISTS prime.outbox (
    outbox_id BIGSERIAL PRIMARY KEY,
    source_topic VARCHAR(255) NOT NULL,
    source_partition INTEGER NOT NULL,
    source_offset BIGINT NOT NULL,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id VARCHAR(255) NOT NULL,
    event_type VARCHAR(20) NOT NULL,
    source_entity VARCHAR(100) NOT NULL,
    payload TEXT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMP WITH TIME ZONE NULL,
    processed_at TIMESTAMP WITH TIME ZONE NULL,
    dead_at TIMESTAMP WITH TIME ZONE NULL,
    last_error TEXT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_outbox_source
    ON prime.outbox(source_topic, source_partition, source_offset);

CREATE INDEX IF NOT EXISTS ix_outbox_pending
    ON prime.outbox(processed_at, dead_at, next_attempt_at)
    WHERE processed_at IS NULL AND dead_at IS NULL;
