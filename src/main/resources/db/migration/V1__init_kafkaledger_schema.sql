-- V1__init_kafkaledger_schema.sql
-- KafkaLedger initial schema
-- Double-entry ledger with account balances

CREATE TABLE account_balances (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id        VARCHAR(100) NOT NULL UNIQUE,
    available_balance NUMERIC(19, 4) NOT NULL DEFAULT 0,
    ledger_balance    NUMERIC(19, 4) NOT NULL DEFAULT 0,
    currency          CHAR(3) NOT NULL,
    account_status    VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    updated_at        TIMESTAMPTZ,
    version           BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT chk_available_balance CHECK (available_balance >= 0),
    CONSTRAINT chk_account_status CHECK (account_status IN ('ACTIVE', 'SUSPENDED', 'CLOSED'))
);

CREATE TABLE ledger_entries (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_ref  VARCHAR(100) NOT NULL,
    account_id       VARCHAR(100) NOT NULL,
    entry_type       VARCHAR(10) NOT NULL,
    amount           NUMERIC(19, 4) NOT NULL,
    currency         CHAR(3) NOT NULL,
    running_balance  NUMERIC(19, 4),
    status           VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    description      VARCHAR(500),
    idempotency_key  VARCHAR(255) UNIQUE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    version          BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT chk_entry_type CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    CONSTRAINT chk_entry_status CHECK (status IN ('PENDING', 'POSTED', 'FAILED', 'REVERSED')),
    CONSTRAINT chk_amount_positive CHECK (amount > 0)
);

-- Indexes for common query patterns
CREATE INDEX idx_ledger_account_id      ON ledger_entries (account_id);
CREATE INDEX idx_ledger_transaction_ref ON ledger_entries (transaction_ref);
CREATE INDEX idx_ledger_created_at      ON ledger_entries (created_at DESC);
CREATE INDEX idx_balance_account_id     ON account_balances (account_id);

-- Seed test accounts
INSERT INTO account_balances (account_id, available_balance, ledger_balance, currency, account_status)
VALUES
    ('ACC-001', 10000.0000, 10000.0000, 'USD', 'ACTIVE'),
    ('ACC-002', 5000.0000,  5000.0000,  'USD', 'ACTIVE'),
    ('ACC-FEE', 0.0000,     0.0000,     'USD', 'ACTIVE');
