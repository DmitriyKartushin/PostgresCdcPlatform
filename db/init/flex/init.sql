-- Init script for Flex domain
-- Flex: Flexible investment programs with personal/corporate plans and accruals

CREATE SCHEMA IF NOT EXISTS flex;

-- ============================================
-- Contracts
-- ============================================

CREATE TABLE flex.contracts (
    contract_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    product_code VARCHAR(50) NOT NULL,
    participant_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE flex.contract_statuses (
    status_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES flex.contracts(contract_id),
    status VARCHAR(50) NOT NULL,
    changed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_flex_contract_statuses_contract_id ON flex.contract_statuses(contract_id);

-- ============================================
-- Participants
-- ============================================

CREATE TABLE flex.participants (
    participant_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    full_name VARCHAR(255) NOT NULL,
    birth_date DATE,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- ============================================
-- Personal Plans
-- ============================================

CREATE TABLE flex.personal_plans (
    plan_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    participant_id BIGINT NOT NULL REFERENCES flex.participants(participant_id),
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_personal_plans_participant_id ON flex.personal_plans(participant_id);

CREATE TABLE flex.personal_contributions (
    contribution_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    plan_id BIGINT NOT NULL REFERENCES flex.personal_plans(plan_id),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_personal_contributions_plan_id ON flex.personal_contributions(plan_id);

-- ============================================
-- Corporate Plans
-- ============================================

CREATE TABLE flex.corporate_plans (
    plan_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    company_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE flex.corporate_members (
    member_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    plan_id BIGINT NOT NULL REFERENCES flex.corporate_plans(plan_id),
    participant_id BIGINT NOT NULL REFERENCES flex.participants(participant_id),
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_corporate_members_plan_id ON flex.corporate_members(plan_id);
CREATE INDEX idx_corporate_members_participant_id ON flex.corporate_members(participant_id);

CREATE TABLE flex.corporate_contributions (
    contribution_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    plan_id BIGINT NOT NULL REFERENCES flex.corporate_plans(plan_id),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_corporate_contributions_plan_id ON flex.corporate_contributions(plan_id);

-- ============================================
-- Accruals
-- ============================================

CREATE TABLE flex.accruals (
    accrual_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    plan_id BIGINT NOT NULL,
    amount NUMERIC(18, 2) NOT NULL,
    accrued_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_accruals_plan_id ON flex.accruals(plan_id);

-- ============================================
-- Accounts
-- ============================================

CREATE TABLE flex.accounts (
    account_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    contract_id BIGINT NOT NULL REFERENCES flex.contracts(contract_id),
    account_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'active',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_flex_accounts_contract_id ON flex.accounts(contract_id);

CREATE TABLE flex.account_balances (
    balance_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES flex.accounts(account_id),
    amount NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_flex_account_balances_account_id ON flex.account_balances(account_id);

-- ============================================
-- Contributions (general)
-- ============================================

CREATE TABLE flex.contributions (
    contribution_id BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    account_id BIGINT NOT NULL REFERENCES flex.accounts(account_id),
    amount NUMERIC(18, 2) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_flex_contributions_account_id ON flex.contributions(account_id);

