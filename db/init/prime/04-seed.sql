-- Demo seed data for Prime domain.
-- Inserts only when prime.contracts is empty, so it is safe to re-run on every start.
-- These rows go through CDC like any other changes (slot is created in 01-init.sql before seed).

DO $$
DECLARE
    v_contract_id BIGINT;
    v_account_id BIGINT;
BEGIN
    IF EXISTS (SELECT 1 FROM prime.contracts) THEN
        RETURN;
    END IF;

    -- Contract 1: Prime.Family → account → two payments
    INSERT INTO prime.contracts (product_code, participant_id, status)
    VALUES ('Prime.Family', 1001, 'active')
    RETURNING contract_id INTO v_contract_id;

    INSERT INTO prime.accounts (contract_id, account_type, status)
    VALUES (v_contract_id, 'settlement', 'active')
    RETURNING account_id INTO v_account_id;

    INSERT INTO prime.payments (account_id, external_ref, amount)
    VALUES
        (v_account_id, 'PAY-SEED-001', 1500.00),
        (v_account_id, 'PAY-SEED-002', 500.50);

    -- Contract 2: Prime.Extended → account → payment
    INSERT INTO prime.contracts (product_code, participant_id, status)
    VALUES ('Prime.Extended', 1002, 'pending')
    RETURNING contract_id INTO v_contract_id;

    INSERT INTO prime.accounts (contract_id, account_type, status)
    VALUES (v_contract_id, 'settlement', 'active')
    RETURNING account_id INTO v_account_id;

    INSERT INTO prime.payments (account_id, external_ref, amount)
    VALUES (v_account_id, 'PAY-SEED-003', 2500.00);
END
$$;
