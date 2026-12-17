-- Real-Time Payment Ledger & Reconciliation Engine (V1)
-- PostgreSQL 16 Schema: Append-Only Double-Entry Accounting + Idempotency + Audit

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- 1. Chart of Accounts
CREATE TABLE IF NOT EXISTS accounts (
    account_id   VARCHAR(32) PRIMARY KEY,
    account_type VARCHAR(16) NOT NULL CHECK (account_type IN ('ASSET', 'LIABILITY', 'REVENUE')),
    name         VARCHAR(100) NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO accounts (account_id, account_type, name)
VALUES
    ('CUSTOMER_CLEARING', 'ASSET', 'Customer Payment Clearing Account'),
    ('MERCHANT_PAYABLE',  'LIABILITY', 'Merchant Settlement Payable'),
    ('PLATFORM_FEE',      'REVENUE', 'Platform Fee Revenue (2%)')
ON CONFLICT (account_id) DO NOTHING;

-- 2. Immutable Ledger Transactions (1 row per settled PAID or REFUNDED event)
CREATE TABLE IF NOT EXISTS ledger_transactions (
    tx_id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_id      VARCHAR(64) NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    event_id        VARCHAR(64) NOT NULL,
    event_type      VARCHAR(16) NOT NULL CHECK (event_type IN ('PAID', 'REFUNDED')),
    merchant_id     VARCHAR(64) NOT NULL,
    customer_id     VARCHAR(64) NOT NULL,
    currency        CHAR(3) NOT NULL CHECK (currency = 'THB'),
    event_timestamp TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_ledger_tx_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT uq_ledger_tx_payment_event_type UNIQUE (payment_id, event_type)
);

CREATE INDEX IF NOT EXISTS idx_ledger_tx_created_at
    ON ledger_transactions (created_at DESC);

-- 3. Immutable Double-Entry Ledger Entries (Debit = +amount, Credit = -amount)
CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id      BIGSERIAL PRIMARY KEY,
    tx_id         UUID NOT NULL REFERENCES ledger_transactions (tx_id),
    account_id    VARCHAR(32) NOT NULL REFERENCES accounts (account_id),
    direction     VARCHAR(6) NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount        NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    signed_amount NUMERIC(18, 2) NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_ledger_entry_sign CHECK (
        (direction = 'DEBIT' AND signed_amount = amount)
        OR (direction = 'CREDIT' AND signed_amount = -amount)
    )
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_tx_id
    ON ledger_entries (tx_id);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_account_created
    ON ledger_entries (account_id, created_at DESC);

-- Append-Only Guard: block UPDATE and DELETE on ledger tables
CREATE OR REPLACE FUNCTION prevent_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'Ledger table % is append-only: % is forbidden', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_ledger_transactions_immutable ON ledger_transactions;
CREATE TRIGGER trg_ledger_transactions_immutable
    BEFORE UPDATE OR DELETE ON ledger_transactions
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

DROP TRIGGER IF EXISTS trg_ledger_entries_immutable ON ledger_entries;
CREATE TRIGGER trg_ledger_entries_immutable
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

-- Zero-Sum Invariant Guard: enforced at transaction COMMIT time
CREATE OR REPLACE FUNCTION enforce_zero_sum_transaction()
RETURNS TRIGGER AS $$
DECLARE
    tx_balance NUMERIC(18, 2);
BEGIN
    SELECT COALESCE(SUM(signed_amount), 0)
      INTO tx_balance
      FROM ledger_entries
     WHERE tx_id = NEW.tx_id;

    IF tx_balance <> 0 THEN
        RAISE EXCEPTION 'Unbalanced double-entry transaction %: SUM(signed_amount) = %',
            NEW.tx_id, tx_balance;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_ledger_entries_zero_sum ON ledger_entries;
CREATE CONSTRAINT TRIGGER trg_ledger_entries_zero_sum
    AFTER INSERT ON ledger_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION enforce_zero_sum_transaction();

-- 4. Pending Out-of-Order Events (REFUNDED arriving before PAID)
CREATE TABLE IF NOT EXISTS pending_events (
    event_id        VARCHAR(64) PRIMARY KEY,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    payment_id      VARCHAR(64) NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    payload         JSONB NOT NULL,
    status          VARCHAR(16) NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING', 'RESOLVED', 'REJECTED', 'EXPIRED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at     TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_pending_payment_open
    ON pending_events (payment_id)
    WHERE status = 'PENDING';

-- 5. Duplicate Events Audit Log (crash-recovery idempotent by Kafka position)
CREATE TABLE IF NOT EXISTS duplicate_events (
    dup_id          BIGSERIAL PRIMARY KEY,
    kafka_partition INT NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    payment_id      VARCHAR(64) NOT NULL,
    event_type      VARCHAR(16) NOT NULL,
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_duplicate_kafka_pos UNIQUE (kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_duplicate_detected_at
    ON duplicate_events (detected_at DESC);

-- 6. Dead Letter Events (crash-recovery idempotent by Kafka position)
CREATE TABLE IF NOT EXISTS dead_letter_events (
    dlq_id          BIGSERIAL PRIMARY KEY,
    kafka_partition INT NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    raw_payload     TEXT NOT NULL,
    error_reason    TEXT NOT NULL,
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_dlq_kafka_pos UNIQUE (kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_dlq_failed_at
    ON dead_letter_events (failed_at DESC);

-- 7. Reconciliation Runs & Discrepancies
CREATE TABLE IF NOT EXISTS reconciliation_runs (
    run_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    file_path      TEXT NOT NULL,
    file_hash      CHAR(64) NOT NULL,
    total_ledger   NUMERIC(18, 2) NOT NULL,
    total_bank     NUMERIC(18, 2) NOT NULL,
    matched_count  INT NOT NULL CHECK (matched_count >= 0),
    mismatch_count INT NOT NULL CHECK (mismatch_count >= 0)
);

CREATE TABLE IF NOT EXISTS reconciliation_discrepancies (
    id               BIGSERIAL PRIMARY KEY,
    run_id           UUID NOT NULL REFERENCES reconciliation_runs (run_id),
    payment_id       VARCHAR(64) NOT NULL,
    discrepancy_type VARCHAR(32) NOT NULL
                     CHECK (discrepancy_type IN ('AMOUNT_MISMATCH', 'MISSING_IN_BANK', 'MISSING_IN_LEDGER')),
    ledger_amount    NUMERIC(18, 2),
    bank_amount      NUMERIC(18, 2),
    diff_amount      NUMERIC(18, 2) NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_recon_disc_run_type
    ON reconciliation_discrepancies (run_id, discrepancy_type);
