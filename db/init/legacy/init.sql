-- Init script for Legacy domain
-- Legacy: Independent product domain with contracts, accounts, contributions, participants, history

CREATE SCHEMA IF NOT EXISTS legacy;

-- ============================================
-- Contracts
-- ============================================

CREATE TABLE legacy.contracts (
    contract_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    product_code VARCHAR(50) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE legacy.contract_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES legacy.contracts(contract_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_legacy_contract_statuses_contract_id ON legacy.contract_statuses(contract_id);

-- ============================================
-- Participants
-- ============================================

CREATE TABLE legacy.participants (
    participant_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    full_name VARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE legacy.participants_history (
    history_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    participant_id BIGINT NOT NULL REFERENCES legacy.participants(participant_id),
    full_name VARCHAR(255),
    status VARCHAR(50),
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_participants_history_participant_id ON legacy.participants_history(participant_id);

-- ============================================
-- Accounts
-- ============================================

CREATE TABLE legacy.accounts (
    account_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES legacy.contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_legacy_accounts_contract_id ON legacy.accounts(contract_id);

CREATE TABLE legacy.accounts_history (
    history_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES legacy.accounts(account_id),
    account_type VARCHAR(50),
    status VARCHAR(50),
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_accounts_history_account_id ON legacy.accounts_history(account_id);

-- ============================================
-- Contributions
-- ============================================

CREATE TABLE legacy.contributions (
    contribution_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES legacy.accounts(account_id),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_legacy_contributions_account_id ON legacy.contributions(account_id);

-- ============================================
-- Account Statuses
-- ============================================

CREATE TABLE legacy.account_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES legacy.accounts(account_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_account_statuses_account_id ON legacy.account_statuses(account_id);

