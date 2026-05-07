-- Migration for Flex domain (initial schema)
-- Run against flex_db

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

CREATE INDEX IF NOT EXISTS idx_flex_contract_statuses_contract_id ON contract_statuses(contract_id);

-- Participants
CREATE TABLE IF NOT EXISTS participants (
    participant_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    full_name VARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- Personal Plans
CREATE TABLE IF NOT EXISTS personal_plans (
    plan_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    participant_id BIGINT NOT NULL REFERENCES participants(participant_id),
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_personal_plans_participant_id ON personal_plans(participant_id);

CREATE TABLE IF NOT EXISTS personal_contributions (
    contribution_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    plan_id BIGINT NOT NULL REFERENCES personal_plans(plan_id),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_personal_contributions_plan_id ON personal_contributions(plan_id);

-- Corporate Plans
CREATE TABLE IF NOT EXISTS corporate_plans (
    plan_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    company_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS corporate_members (
    member_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    plan_id BIGINT NOT NULL REFERENCES corporate_plans(plan_id),
    participant_id BIGINT NOT NULL REFERENCES participants(participant_id),
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_corporate_members_plan_id ON corporate_members(plan_id);
CREATE INDEX IF NOT EXISTS idx_corporate_members_participant_id ON corporate_members(participant_id);

CREATE TABLE IF NOT EXISTS corporate_contributions (
    contribution_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    plan_id BIGINT NOT NULL REFERENCES corporate_plans(plan_id),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_corporate_contributions_plan_id ON corporate_contributions(plan_id);

-- Accruals
CREATE TABLE IF NOT EXISTS accruals (
    accrual_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    plan_id BIGINT NOT NULL,
    amount NUMERIC(18, 2) NOT NULL,
    accrued_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_accruals_plan_id ON accruals(plan_id);

-- Accounts
CREATE TABLE IF NOT EXISTS accounts (
    account_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_flex_accounts_contract_id ON accounts(contract_id);

CREATE TABLE IF NOT EXISTS account_balances (
    balance_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES accounts(account_id),
    amount NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_flex_account_balances_account_id ON account_balances(account_id);

-- Contributions (general)
CREATE TABLE IF NOT EXISTS contributions (
    contribution_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES accounts(account_id),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_flex_contributions_account_id ON contributions(account_id);

COMMIT;
