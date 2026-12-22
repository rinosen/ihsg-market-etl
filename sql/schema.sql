-- =============================================================================
-- Automated IHSG Market Data ETL — Core SQLite Database Schema (Silver Layer)
-- =============================================================================
-- Design principles:
--   1. Star-inspired separation: `dim_tickers` holds slow-changing metadata,
--      while `fact_daily_ohlcv` stores dense daily time-series observations.
--   2. Strict database-level constraints (`CHECK`, `PRIMARY KEY`, `FOREIGN KEY`)
--      act as a second line of defense behind Python validation.
--   3. Operational observability: `etl_runs` and `data_quality_logs` track
--      every pipeline execution so failures and anomalies are auditable.
--   4. Migration readiness: standard SQL types and `ON CONFLICT` upsert keys
--      map directly to `sql/schema_postgres.sql` with minimal code changes.
-- =============================================================================

PRAGMA foreign_keys = ON;

-- -----------------------------------------------------------------------------
-- 1. Dimension Table: Tracked IDX (.JK) Equities
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_tickers (
    ticker        TEXT    PRIMARY KEY,
    company_name  TEXT    NOT NULL,
    sector        TEXT    NOT NULL,
    exchange      TEXT    NOT NULL DEFAULT 'IDX',
    currency      TEXT    NOT NULL DEFAULT 'IDR',
    is_active     INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at    TEXT    NOT NULL
);

-- -----------------------------------------------------------------------------
-- 2. Fact Table: Daily OHLCV Market Data (Time-Series)
-- -----------------------------------------------------------------------------
-- WHY composite PRIMARY KEY (ticker, trade_date):
--   - Uniquely identifies one daily candle per Indonesian stock.
--   - Enables idempotent `ON CONFLICT (ticker, trade_date) DO UPDATE` upserts.
--   - Creates an automatic B-tree index ordered by (ticker, trade_date),
--     which directly accelerates `PARTITION BY ticker ORDER BY trade_date`
--     window functions in our analytical SQL queries.
-- WHY TEXT for `trade_date`:
--   - SQLite has no native DATE type; ISO-8601 strings ('YYYY-MM-DD') sort
--     chronologically and compare identically to native DATE columns.
CREATE TABLE IF NOT EXISTS fact_daily_ohlcv (
    ticker         TEXT    NOT NULL,
    trade_date     TEXT    NOT NULL,
    open           REAL    NOT NULL CHECK (open > 0),
    high           REAL    NOT NULL CHECK (high > 0),
    low            REAL    NOT NULL CHECK (low > 0),
    close          REAL    NOT NULL CHECK (close > 0),
    adj_close      REAL    NOT NULL CHECK (adj_close > 0),
    volume         INTEGER NOT NULL CHECK (volume >= 0),
    dividends      REAL    NOT NULL DEFAULT 0.0 CHECK (dividends >= 0),
    stock_splits   REAL    NOT NULL DEFAULT 0.0 CHECK (stock_splits >= 0),
    source         TEXT    NOT NULL DEFAULT 'yfinance',
    raw_file_path  TEXT,
    ingested_at    TEXT    NOT NULL,

    PRIMARY KEY (ticker, trade_date),
    CHECK (high >= low),
    FOREIGN KEY (ticker) REFERENCES dim_tickers (ticker)
);

-- Secondary index optimized for cross-sectional daily screener queries
-- (e.g., "show all stocks with anomalies on the most recent trading date").
CREATE INDEX IF NOT EXISTS idx_ohlcv_trade_date_ticker
    ON fact_daily_ohlcv (trade_date DESC, ticker);

-- -----------------------------------------------------------------------------
-- 3. Operational Metadata: ETL Run Audit Log
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl_runs (
    run_id            TEXT    PRIMARY KEY,
    started_at        TEXT    NOT NULL,
    finished_at       TEXT,
    mode              TEXT    NOT NULL CHECK (mode IN ('backfill', 'incremental', 'replay')),
    status            TEXT    NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'PARTIAL_SUCCESS', 'FAILED')),
    tickers_requested INTEGER NOT NULL DEFAULT 0,
    tickers_succeeded INTEGER NOT NULL DEFAULT 0,
    rows_extracted    INTEGER NOT NULL DEFAULT 0,
    rows_valid        INTEGER NOT NULL DEFAULT 0,
    rows_quarantined  INTEGER NOT NULL DEFAULT 0,
    rows_upserted     INTEGER NOT NULL DEFAULT 0,
    dq_warnings       INTEGER NOT NULL DEFAULT 0,
    dq_failures       INTEGER NOT NULL DEFAULT 0,
    error_message     TEXT
);

CREATE INDEX IF NOT EXISTS idx_etl_runs_started_at
    ON etl_runs (started_at DESC);

-- -----------------------------------------------------------------------------
-- 4. Operational Metadata: Automated Data Quality Check Results
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS data_quality_logs (
    log_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id         TEXT    NOT NULL,
    checked_at     TEXT    NOT NULL,
    ticker         TEXT    NOT NULL,
    check_name     TEXT    NOT NULL,
    status         TEXT    NOT NULL CHECK (status IN ('PASS', 'INFO', 'WARNING', 'FAIL')),
    affected_rows  INTEGER NOT NULL DEFAULT 0,
    details        TEXT,

    FOREIGN KEY (run_id) REFERENCES etl_runs (run_id)
);

CREATE INDEX IF NOT EXISTS idx_dq_logs_run_status
    ON data_quality_logs (run_id, status);
