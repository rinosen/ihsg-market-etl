-- =============================================================================
-- Analytical SQL Layer: Per-Ticker Coverage & Latest Trading Snapshot
-- =============================================================================
-- Used by the dashboard's Pipeline Health & Market Overview views to inspect
-- date coverage, row counts, and the most recent trading session per IDX stock.
-- =============================================================================

WITH ordered_prices AS (
    SELECT
        f.ticker,
        d.company_name,
        d.sector,
        f.trade_date,
        f.close,
        f.volume,
        LAG(f.close, 1) OVER (
            PARTITION BY f.ticker
            ORDER BY f.trade_date
        ) AS prev_close,
        ROW_NUMBER() OVER (
            PARTITION BY f.ticker
            ORDER BY f.trade_date DESC
        ) AS rn_latest
    FROM fact_daily_ohlcv AS f
    INNER JOIN dim_tickers AS d
        ON d.ticker = f.ticker
),

coverage AS (
    SELECT
        ticker,
        MIN(trade_date) AS first_trade_date,
        MAX(trade_date) AS latest_trade_date,
        COUNT(*)        AS total_trading_days
    FROM fact_daily_ohlcv
    GROUP BY ticker
)

SELECT
    o.ticker,
    o.company_name,
    o.sector,
    c.first_trade_date,
    c.latest_trade_date,
    c.total_trading_days,
    o.close AS latest_close,
    o.volume AS latest_volume,
    CASE
        WHEN o.prev_close IS NOT NULL AND o.prev_close > 0
            THEN ROUND(((o.close - o.prev_close) / o.prev_close) * 100.0, 2)
        ELSE NULL
    END AS latest_return_pct
FROM ordered_prices AS o
INNER JOIN coverage AS c
    ON c.ticker = o.ticker
WHERE o.rn_latest = 1
ORDER BY o.ticker ASC;
