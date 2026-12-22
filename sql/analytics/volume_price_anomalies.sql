-- =============================================================================
-- Analytical SQL Layer: Volume & Price Anomaly Detection (IDX / IHSG)
-- =============================================================================
-- WHY this logic lives in SQL instead of pandas:
--   1. Pushing set-based window calculations down to the database keeps the
--      analytics layer reusable across dashboards, ad-hoc SQL notebooks, and
--      downstream alerting jobs without duplicating Python code.
--   2. Window frames (`ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING`) strictly
--      exclude the current trading day from its own baseline so a massive spike
--      cannot inflate its own rolling average/std dev ("self-contamination").
--   3. SQLite does not provide a built-in `STDDEV()` window aggregate, so we
--      compute Bessel-corrected sample variance using the algebraic identity:
--          Var_samp(X) = (N / (N - 1)) * (E[X^2] - E[X]^2)
--      and register a safe `SQRT()` function on the SQLite connection in Python.
--   4. Named parameters (`:vol_zscore_threshold`, etc.) use `COALESCE` defaults
--      so this file works BOTH programmatically from Python/Streamlit AND when
--      run standalone in the SQLite CLI.
-- =============================================================================

WITH params AS (
    SELECT
        COALESCE(:min_baseline_days, 20)        AS min_baseline_days,
        COALESCE(:vol_zscore_threshold, 2.0)    AS vol_zscore_threshold,
        COALESCE(:vol_ratio_threshold, 2.0)     AS vol_ratio_threshold,
        COALESCE(:price_zscore_threshold, 2.5)  AS price_zscore_threshold,
        COALESCE(:breakout_return_pct, 2.0)     AS breakout_return_pct
),

-- Step 1: Join dimension metadata and fetch previous-day close using LAG().
-- Also scale positive volume into millions of shares (`valid_vol_m`):
--   - Scaling keeps squared values numerically well-behaved in 64-bit floats.
--   - Treating `volume = 0` (IDX suspension or feed glitch) as NULL prevents
--     zero-volume outliers from dragging down the 20-day rolling volume mean.
base_prices AS (
    SELECT
        f.ticker,
        d.company_name,
        d.sector,
        f.trade_date,
        f.open,
        f.high,
        f.low,
        f.close,
        f.adj_close,
        f.volume,
        LAG(f.close, 1) OVER (
            PARTITION BY f.ticker
            ORDER BY f.trade_date
        ) AS prev_close,
        CASE
            WHEN f.volume > 0 THEN CAST(f.volume AS REAL) / 1000000.0
            ELSE NULL
        END AS valid_vol_m
    FROM fact_daily_ohlcv AS f
    INNER JOIN dim_tickers AS d
        ON d.ticker = f.ticker
),

-- Step 2: Calculate daily price return (%) relative to the previous trading day.
-- Separated into its own CTE because SQL forbids nesting window functions
-- inside another window function (we need rolling stats over `daily_return_pct`).
daily_returns AS (
    SELECT
        ticker,
        company_name,
        sector,
        trade_date,
        open,
        high,
        low,
        close,
        adj_close,
        volume,
        prev_close,
        valid_vol_m,
        CASE
            WHEN prev_close IS NOT NULL AND prev_close > 0
                THEN ((close - prev_close) / prev_close) * 100.0
            ELSE NULL
        END AS daily_return_pct
    FROM base_prices
),

-- Step 3: Compute rolling 20-trading-day baseline moments strictly EXCLUDING
-- the current row (`20 PRECEDING AND 1 PRECEDING`).
rolling_baseline AS (
    SELECT
        ticker,
        company_name,
        sector,
        trade_date,
        open,
        high,
        low,
        close,
        adj_close,
        volume,
        prev_close,
        daily_return_pct,

        -- Volume rolling moments (in millions of shares)
        COUNT(valid_vol_m) OVER (
            PARTITION BY ticker
            ORDER BY trade_date
            ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
        ) AS vol_baseline_days,
        AVG(valid_vol_m) OVER (
            PARTITION BY ticker
            ORDER BY trade_date
            ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
        ) AS avg_vol_m_20d,
        AVG(valid_vol_m * valid_vol_m) OVER (
            PARTITION BY ticker
            ORDER BY trade_date
            ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
        ) AS avg_vol_m_sq_20d,

        -- Daily return rolling moments (in percentage points)
        COUNT(daily_return_pct) OVER (
            PARTITION BY ticker
            ORDER BY trade_date
            ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
        ) AS ret_baseline_days,
        AVG(daily_return_pct) OVER (
            PARTITION BY ticker
            ORDER BY trade_date
            ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
        ) AS avg_ret_20d,
        AVG(daily_return_pct * daily_return_pct) OVER (
            PARTITION BY ticker
            ORDER BY trade_date
            ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
        ) AS avg_ret_sq_20d,

        -- 20-day price range context (helps confirm genuine price breakouts)
        MAX(high) OVER (
            PARTITION BY ticker
            ORDER BY trade_date
            ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
        ) AS rolling_high_20d,
        MIN(low) OVER (
            PARTITION BY ticker
            ORDER BY trade_date
            ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
        ) AS rolling_low_20d
    FROM daily_returns
),

-- Step 4: Derive Bessel-corrected sample variance once baseline warmup is met.
-- The inner `CASE WHEN ... > 0.0` guards against tiny negative rounding noise
-- (e.g., -1e-12) in `E[X^2] - E[X]^2` when all observations are nearly equal.
baseline_variance AS (
    SELECT
        r.*,
        CASE
            WHEN r.vol_baseline_days >= p.min_baseline_days
             AND r.vol_baseline_days > 1
                THEN (CAST(r.vol_baseline_days AS REAL) / (r.vol_baseline_days - 1)) * (
                    CASE
                        WHEN (r.avg_vol_m_sq_20d - (r.avg_vol_m_20d * r.avg_vol_m_20d)) > 0.0
                            THEN (r.avg_vol_m_sq_20d - (r.avg_vol_m_20d * r.avg_vol_m_20d))
                        ELSE 0.0
                    END
                )
            ELSE NULL
        END AS vol_sample_var_m,

        CASE
            WHEN r.ret_baseline_days >= p.min_baseline_days
             AND r.ret_baseline_days > 1
                THEN (CAST(r.ret_baseline_days AS REAL) / (r.ret_baseline_days - 1)) * (
                    CASE
                        WHEN (r.avg_ret_sq_20d - (r.avg_ret_20d * r.avg_ret_20d)) > 0.0
                            THEN (r.avg_ret_sq_20d - (r.avg_ret_20d * r.avg_ret_20d))
                        ELSE 0.0
                    END
                )
            ELSE NULL
        END AS ret_sample_var
    FROM rolling_baseline AS r
    CROSS JOIN params AS p
),

-- Step 5: Convert moments back to share-level standard deviation & compute Z-scores.
scored AS (
    SELECT
        v.ticker,
        v.company_name,
        v.sector,
        v.trade_date,
        v.open,
        v.high,
        v.low,
        v.close,
        v.adj_close,
        v.prev_close,
        v.daily_return_pct,
        v.volume,
        v.vol_baseline_days,
        v.rolling_high_20d,
        v.rolling_low_20d,

        CASE
            WHEN v.vol_sample_var_m IS NOT NULL
                THEN v.avg_vol_m_20d * 1000000.0
            ELSE NULL
        END AS rolling_avg_vol_20d,

        CASE
            WHEN v.vol_sample_var_m IS NOT NULL
                THEN SQRT(v.vol_sample_var_m) * 1000000.0
            ELSE NULL
        END AS rolling_std_vol_20d,

        CASE
            WHEN v.ret_sample_var IS NOT NULL
                THEN v.avg_ret_20d
            ELSE NULL
        END AS rolling_avg_return_20d,

        CASE
            WHEN v.ret_sample_var IS NOT NULL
                THEN SQRT(v.ret_sample_var)
            ELSE NULL
        END AS rolling_std_return_20d
    FROM baseline_variance AS v
),

ratios_and_zscores AS (
    SELECT
        s.*,
        CASE
            WHEN s.rolling_avg_vol_20d IS NOT NULL AND s.rolling_avg_vol_20d > 0
                THEN CAST(s.volume AS REAL) / s.rolling_avg_vol_20d
            ELSE NULL
        END AS volume_ratio,

        CASE
            WHEN s.rolling_std_vol_20d IS NOT NULL AND s.rolling_std_vol_20d > 0
                THEN (CAST(s.volume AS REAL) - s.rolling_avg_vol_20d) / s.rolling_std_vol_20d
            ELSE NULL
        END AS vol_zscore,

        CASE
            WHEN s.rolling_std_return_20d IS NOT NULL AND s.rolling_std_return_20d > 0
                THEN (s.daily_return_pct - s.rolling_avg_return_20d) / s.rolling_std_return_20d
            ELSE NULL
        END AS return_zscore
    FROM scored AS s
),

-- Step 6: Assign human-readable anomaly signals based on configurable thresholds.
classified AS (
    SELECT
        z.ticker,
        z.company_name,
        z.sector,
        z.trade_date,
        z.open,
        z.high,
        z.low,
        z.close,
        z.adj_close,
        z.prev_close,
        ROUND(z.daily_return_pct, 2)          AS daily_return_pct,
        z.volume,
        ROUND(z.rolling_avg_vol_20d, 0)       AS rolling_avg_vol_20d,
        ROUND(z.rolling_std_vol_20d, 0)       AS rolling_std_vol_20d,
        ROUND(z.volume_ratio, 2)              AS volume_ratio,
        ROUND(z.vol_zscore, 2)                AS vol_zscore,
        ROUND(z.rolling_avg_return_20d, 2)    AS rolling_avg_return_20d,
        ROUND(z.rolling_std_return_20d, 2)    AS rolling_std_return_20d,
        ROUND(z.return_zscore, 2)             AS return_zscore,
        z.vol_baseline_days,
        CASE
            WHEN z.rolling_high_20d IS NOT NULL AND z.close > z.rolling_high_20d
                THEN 1
            ELSE 0
        END AS is_20d_high_breakout,
        CASE
            WHEN z.vol_baseline_days < p.min_baseline_days
                THEN 'INSUFFICIENT_HISTORY'
            WHEN z.vol_zscore >= p.vol_zscore_threshold
             AND z.volume_ratio >= p.vol_ratio_threshold
             AND (z.daily_return_pct >= p.breakout_return_pct OR z.return_zscore >= 1.5)
                THEN 'UNUSUAL_VOLUME_BREAKOUT'
            WHEN z.vol_zscore >= p.vol_zscore_threshold
             AND z.volume_ratio >= p.vol_ratio_threshold
             AND (z.daily_return_pct <= -p.breakout_return_pct OR z.return_zscore <= -1.5)
                THEN 'HIGH_VOLUME_SELLOFF'
            WHEN z.vol_zscore >= p.vol_zscore_threshold
             AND z.volume_ratio >= p.vol_ratio_threshold
                THEN 'VOLUME_SPIKE_NEUTRAL'
            WHEN z.return_zscore >= p.price_zscore_threshold
                THEN 'EXTREME_PRICE_SURGE'
            WHEN z.return_zscore <= -p.price_zscore_threshold
                THEN 'EXTREME_PRICE_DROP'
            ELSE 'NORMAL'
        END AS anomaly_signal
    FROM ratios_and_zscores AS z
    CROSS JOIN params AS p
)

SELECT
    c.*,
    CASE
        WHEN c.anomaly_signal NOT IN ('NORMAL', 'INSUFFICIENT_HISTORY')
            THEN 1
        ELSE 0
    END AS is_anomaly
FROM classified AS c
ORDER BY
    c.trade_date DESC,
    is_anomaly DESC,
    ABS(COALESCE(c.vol_zscore, 0.0)) DESC,
    c.ticker ASC;
