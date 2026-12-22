-- =============================================================================
-- Automated IHSG Market Data ETL — Reference PostgreSQL Schema
-- =============================================================================
-- This file is NOT executed in default SQLite mode. It documents the exact
-- PostgreSQL DDL equivalent so you can migrate to local PostgreSQL, Neon, or
-- Supabase with zero conceptual redesign:
--   - TEXT dates/timestamps  -> DATE / TIMESTAMPTZ
--   - REAL prices            -> NUMERIC(14, 2) (exact decimal precision for IDR)
--   - INTEGER volume         -> BIGINT (safe for high-volume IDX stocks like GOTO.JK)
--   - INTEGER AUTOINCREMENT  -> BIGSERIAL
--   - Note: `ON CONFLICT (ticker, trade_date) DO UPDATE` works identically!
-- =============================================================================

CREATE TABLE IF NOT EXISTS dim_tickers (
    ticker        VARCHAR(20)  PRIMARY KEY,
    company_name  VARCHAR(150) NOT NULL,
    sector        VARCHAR(80)  NOT NULL,
    exchange      VARCHAR(20)  NOT NULL DEFAULT 'IDX',
    currency      VARCHAR(10)  NOT NULL DEFAULT 'IDR',
    is_active     BOOLEAN      NOT NULL DEFAULT TRUE,
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fact_daily_ohlcv (
    ticker         VARCHAR(20)    NOT NULL REFERENCES dim_tickers (ticker),
    trade_date     DATE           NOT NULL,
    open           NUMERIC(14, 2) NOT NULL CHECK (open > 0),
    high           NUMERIC(14, 2) NOT NULL CHECK (high > 0),
    low            NUMERIC(14, 2) NOT NULL CHECK (low > 0),
    close          NUMERIC(14, 2) NOT NULL CHECK (close > 0),
    adj_close      NUMERIC(14, 4) NOT NULL CHECK (adj_close > 0),
    volume         BIGINT         NOT NULL CHECK (volume >= 0),
    dividends      NUMERIC(14, 4) NOT NULL DEFAULT 0.0 CHECK (dividends >= 0),
    stock_splits   NUMERIC(10, 4) NOT NULL DEFAULT 0.0 CHECK (stock_splits >= 0),
    source         VARCHAR(30)    NOT NULL DEFAULT 'yfinance',
    raw_file_path  TEXT,
    ingested_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW(),

    PRIMARY KEY (ticker, trade_date),
    CHECK (high >= low)
);

CREATE INDEX IF NOT EXISTS idx_ohlcv_trade_date_ticker
    ON fact_daily_ohlcv (trade_date DESC, ticker);

CREATE TABLE IF NOT EXISTS etl_runs (
    run_id            UUID        PRIMARY KEY,
    started_at        TIMESTAMPTZ NOT NULL,
    finished_at       TIMESTAMPTZ,
    mode              VARCHAR(20) NOT NULL CHECK (mode IN ('backfill', 'incremental', 'replay')),
    status            VARCHAR(20) NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'PARTIAL_SUCCESS', 'FAILED')),
    tickers_requested INTEGER     NOT NULL DEFAULT 0,
    tickers_succeeded INTEGER     NOT NULL DEFAULT 0,
    rows_extracted    INTEGER     NOT NULL DEFAULT 0,
    rows_valid        INTEGER     NOT NULL DEFAULT 0,
    rows_quarantined  INTEGER     NOT NULL DEFAULT 0,
    rows_upserted     INTEGER     NOT NULL DEFAULT 0,
    dq_warnings       INTEGER     NOT NULL DEFAULT 0,
    dq_failures       INTEGER     NOT NULL DEFAULT 0,
    error_message     TEXT
);

CREATE INDEX IF NOT EXISTS idx_etl_runs_started_at
    ON etl_runs (started_at DESC);

CREATE TABLE IF NOT EXISTS data_quality_logs (
    log_id         BIGSERIAL   PRIMARY KEY,
    run_id         UUID        NOT NULL REFERENCES etl_runs (run_id),
    checked_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ticker         VARCHAR(20) NOT NULL,
    check_name     VARCHAR(80) NOT NULL,
    status         VARCHAR(20) NOT NULL CHECK (status IN ('PASS', 'INFO', 'WARNING', 'FAIL')),
    affected_rows  INTEGER     NOT NULL DEFAULT 0,
    details        TEXT
);

CREATE INDEX IF NOT EXISTS idx_dq_logs_run_status
    ON data_quality_logs (run_id, status);
