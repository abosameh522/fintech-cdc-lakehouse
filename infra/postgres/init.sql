-- =============================================================================
-- PostgreSQL 16 Initialization Script
-- Real-Time FinTech CDC Lakehouse & Fraud Engine
-- =============================================================================
-- Runs automatically on first container startup against POSTGRES_DB (fintech_oltp).

-- 1. Create dedicated metadata database for Iceberg REST Catalog JDBC backend
CREATE DATABASE iceberg_catalog;

-- 2. FinTech OLTP Schema (fintech_oltp.public)
--    All monetary columns use NUMERIC(18, 4) — NEVER FLOAT/DOUBLE.
--    All 4 tables use REPLICA IDENTITY FULL for complete Debezium CDC envelopes.

-- 2.1 Accounts
CREATE TABLE IF NOT EXISTS public.accounts (
    account_id      UUID            PRIMARY KEY,
    customer_id     UUID            NOT NULL,
    account_number  VARCHAR(32)     NOT NULL UNIQUE,
    account_type    VARCHAR(20)     NOT NULL CHECK (account_type IN ('CHECKING', 'SAVINGS', 'CREDIT', 'MERCHANT_SETTLEMENT')),
    currency        CHAR(3)         NOT NULL DEFAULT 'USD',
    status          VARCHAR(20)     NOT NULL CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED')),
    credit_limit    NUMERIC(18, 4)  NOT NULL DEFAULT 0.0000 CHECK (credit_limit >= 0),
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_accounts_customer_id ON public.accounts(customer_id);
CREATE INDEX IF NOT EXISTS idx_accounts_status ON public.accounts(status);
ALTER TABLE public.accounts REPLICA IDENTITY FULL;

-- 2.2 Merchants
CREATE TABLE IF NOT EXISTS public.merchants (
    merchant_id     UUID            PRIMARY KEY,
    merchant_name   VARCHAR(120)    NOT NULL,
    mcc_code        CHAR(4)         NOT NULL,
    country_code    CHAR(2)         NOT NULL DEFAULT 'US',
    risk_tier       VARCHAR(16)     NOT NULL CHECK (risk_tier IN ('LOW', 'MEDIUM', 'HIGH')),
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_merchants_risk_tier ON public.merchants(risk_tier);
ALTER TABLE public.merchants REPLICA IDENTITY FULL;

-- 2.3 Transactions
CREATE TABLE IF NOT EXISTS public.transactions (
    transaction_id    UUID            PRIMARY KEY,
    account_id        UUID            NOT NULL REFERENCES public.accounts(account_id),
    merchant_id       UUID            NOT NULL REFERENCES public.merchants(merchant_id),
    transaction_type  VARCHAR(20)     NOT NULL CHECK (transaction_type IN ('PURCHASE', 'REFUND', 'TRANSFER', 'WITHDRAWAL', 'DEPOSIT')),
    status            VARCHAR(20)     NOT NULL CHECK (status IN ('COMPLETED', 'PENDING', 'DECLINED', 'REVERSED')),
    amount            NUMERIC(18, 4)  NOT NULL CHECK (amount > 0),
    fee_amount        NUMERIC(18, 4)  NOT NULL DEFAULT 0.0000 CHECK (fee_amount >= 0),
    currency          CHAR(3)         NOT NULL DEFAULT 'USD',
    event_time        TIMESTAMPTZ     NOT NULL,
    created_at        TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_transactions_account_event_time ON public.transactions(account_id, event_time);
CREATE INDEX IF NOT EXISTS idx_transactions_merchant_id ON public.transactions(merchant_id);
CREATE INDEX IF NOT EXISTS idx_transactions_status_currency ON public.transactions(status, currency);
ALTER TABLE public.transactions REPLICA IDENTITY FULL;

-- 2.4 Double-Entry Ledger Entries
-- Every COMPLETED transaction inserts exactly 2 balanced rows (1 DEBIT + 1 CREDIT).
CREATE TABLE IF NOT EXISTS public.ledger_entries (
    ledger_entry_id   UUID            PRIMARY KEY,
    transaction_id    UUID            NOT NULL REFERENCES public.transactions(transaction_id),
    account_id        UUID            NOT NULL REFERENCES public.accounts(account_id),
    entry_type        VARCHAR(10)     NOT NULL CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    amount            NUMERIC(18, 4)  NOT NULL CHECK (amount > 0),
    currency          CHAR(3)         NOT NULL DEFAULT 'USD',
    event_time        TIMESTAMPTZ     NOT NULL,
    created_at        TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_transaction_id ON public.ledger_entries(transaction_id);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_account_event_time ON public.ledger_entries(account_id, event_time);
ALTER TABLE public.ledger_entries REPLICA IDENTITY FULL;
