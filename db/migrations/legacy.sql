-- Migration for Legacy domain (initial schema)
-- Run against legacy_db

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

CREATE INDEX IF NOT EXISTS idx_legacy_contract_statuses_contract_id ON contract_statuses(contract_id);

-- Participants
CREATE TABLE IF NOT EXISTS participants (
    participant_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    full_name VARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS participants_history (
    history_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    participant_id BIGINT NOT NULL REFERENCES participants(participant_id),
    full_name VARCHAR(255),
    status VARCHAR(50),
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_participants_history_participant_id ON participants_history(participant_id);

-- Accounts
CREATE TABLE IF NOT EXISTS accounts (
    account_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_legacy_accounts_contract_id ON accounts(contract_id);

CREATE TABLE IF NOT EXISTS accounts_history (
    history_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES accounts(account_id),
    account_type VARCHAR(50),
    status VARCHAR(50),
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_accounts_history_account_id ON accounts_history(account_id);

-- Contributions
CREATE TABLE IF NOT EXISTS contributions (
    contribution_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES accounts(account_id),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_legacy_contributions_account_id ON contributions(account_id);

-- Account Statuses
CREATE TABLE IF NOT EXISTS account_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES accounts(account_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_account_statuses_account_id ON account_statuses(account_id);

COMMIT;
