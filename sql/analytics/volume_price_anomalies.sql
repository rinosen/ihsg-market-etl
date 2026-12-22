-- Analytical SQL Layer: IDX / IHSG Volume & Price Anomaly Detection
-- Uses ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING to exclude today from its own baseline
-- (prevents self-contamination) and Bessel-corrected sample variance + Python-registered SQRT().

WITH params AS (
    SELECT
        COALESCE(:min_baseline_days, 20)        AS min_baseline_days,
        COALESCE(:vol_zscore_threshold, 2.0)    AS vol_zscore_threshold,
        COALESCE(:vol_ratio_threshold, 2.0)     AS vol_ratio_threshold,
        COALESCE(:price_zscore_threshold, 2.5)  AS price_zscore_threshold,
        COALESCE(:breakout_return_pct, 2.0)     AS breakout_return_pct
),

base_prices AS (
    SELECT
        f.ticker, d.company_name, d.sector, f.trade_date,
        f.open, f.high, f.low, f.close, f.adj_close, f.volume,
        LAG(f.close, 1) OVER (PARTITION BY f.ticker ORDER BY f.trade_date) AS prev_close,
        -- Scale positive volume to millions (float stability) and exclude vol=0 glitches via NULL.
        CASE WHEN f.volume > 0 THEN CAST(f.volume AS REAL) / 1000000.0 END AS valid_vol_m
    FROM fact_daily_ohlcv AS f
    INNER JOIN dim_tickers AS d ON d.ticker = f.ticker
),

daily_returns AS (
    SELECT
        b.*,
        CASE WHEN b.prev_close > 0 THEN ((b.close - b.prev_close) / b.prev_close) * 100.0 END AS daily_return_pct
    FROM base_prices AS b
),

rolling_baseline AS (
    SELECT
        r.*,
        COUNT(r.valid_vol_m) OVER w                        AS vol_baseline_days,
        AVG(r.valid_vol_m) OVER w                          AS avg_vol_m_20d,
        AVG(r.valid_vol_m * r.valid_vol_m) OVER w          AS avg_vol_m_sq_20d,
        COUNT(r.daily_return_pct) OVER w                   AS ret_baseline_days,
        AVG(r.daily_return_pct) OVER w                     AS avg_ret_20d,
        AVG(r.daily_return_pct * r.daily_return_pct) OVER w AS avg_ret_sq_20d,
        MAX(r.high) OVER w                                 AS rolling_high_20d
    FROM daily_returns AS r
    WINDOW w AS (PARTITION BY r.ticker ORDER BY r.trade_date ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING)
),

baseline_variance AS (
    SELECT
        r.*,
        -- Bessel-corrected sample variance: (N / (N - 1)) * max(0, E[X^2] - E[X]^2).
        CASE
            WHEN r.vol_baseline_days >= p.min_baseline_days AND r.vol_baseline_days > 1
                THEN (CAST(r.vol_baseline_days AS REAL) / (r.vol_baseline_days - 1)) * (
                    CASE WHEN r.avg_vol_m_sq_20d > r.avg_vol_m_20d * r.avg_vol_m_20d
                         THEN r.avg_vol_m_sq_20d - r.avg_vol_m_20d * r.avg_vol_m_20d ELSE 0.0 END
                )
        END AS vol_sample_var_m,
        CASE
            WHEN r.ret_baseline_days >= p.min_baseline_days AND r.ret_baseline_days > 1
                THEN (CAST(r.ret_baseline_days AS REAL) / (r.ret_baseline_days - 1)) * (
                    CASE WHEN r.avg_ret_sq_20d > r.avg_ret_20d * r.avg_ret_20d
                         THEN r.avg_ret_sq_20d - r.avg_ret_20d * r.avg_ret_20d ELSE 0.0 END
                )
        END AS ret_sample_var
    FROM rolling_baseline AS r
    CROSS JOIN params AS p
),

scored AS (
    SELECT
        v.*,
        CASE WHEN v.vol_sample_var_m IS NOT NULL THEN v.avg_vol_m_20d * 1000000.0 END      AS rolling_avg_vol_20d,
        CASE WHEN v.vol_sample_var_m IS NOT NULL THEN SQRT(v.vol_sample_var_m) * 1000000.0 END AS rolling_std_vol_20d,
        CASE WHEN v.ret_sample_var   IS NOT NULL THEN v.avg_ret_20d END                    AS rolling_avg_return_20d,
        CASE WHEN v.ret_sample_var   IS NOT NULL THEN SQRT(v.ret_sample_var) END           AS rolling_std_return_20d
    FROM baseline_variance AS v
),

ratios_and_zscores AS (
    SELECT
        s.*,
        CASE WHEN s.rolling_avg_vol_20d > 0 THEN CAST(s.volume AS REAL) / s.rolling_avg_vol_20d END AS volume_ratio,
        CASE WHEN s.rolling_std_vol_20d > 0 THEN (CAST(s.volume AS REAL) - s.rolling_avg_vol_20d) / s.rolling_std_vol_20d END AS vol_zscore,
        CASE WHEN s.rolling_std_return_20d > 0 THEN (s.daily_return_pct - s.rolling_avg_return_20d) / s.rolling_std_return_20d END AS return_zscore
    FROM scored AS s
),

classified AS (
    SELECT
        z.ticker, z.company_name, z.sector, z.trade_date,
        z.open, z.high, z.low, z.close, z.adj_close, z.prev_close,
        ROUND(z.daily_return_pct, 2)       AS daily_return_pct,
        z.volume,
        ROUND(z.rolling_avg_vol_20d, 0)    AS rolling_avg_vol_20d,
        ROUND(z.rolling_std_vol_20d, 0)    AS rolling_std_vol_20d,
        ROUND(z.volume_ratio, 2)           AS volume_ratio,
        ROUND(z.vol_zscore, 2)             AS vol_zscore,
        ROUND(z.rolling_avg_return_20d, 2) AS rolling_avg_return_20d,
        ROUND(z.rolling_std_return_20d, 2) AS rolling_std_return_20d,
        ROUND(z.return_zscore, 2)          AS return_zscore,
        z.vol_baseline_days,
        CASE WHEN z.rolling_high_20d IS NOT NULL AND z.close > z.rolling_high_20d THEN 1 ELSE 0 END AS is_20d_high_breakout,
        CASE
            WHEN z.vol_baseline_days < p.min_baseline_days
                THEN 'INSUFFICIENT_HISTORY'
            WHEN z.vol_zscore >= p.vol_zscore_threshold AND z.volume_ratio >= p.vol_ratio_threshold
             AND (z.daily_return_pct >= p.breakout_return_pct OR z.return_zscore >= 1.5)
                THEN 'UNUSUAL_VOLUME_BREAKOUT'
            WHEN z.vol_zscore >= p.vol_zscore_threshold AND z.volume_ratio >= p.vol_ratio_threshold
             AND (z.daily_return_pct <= -p.breakout_return_pct OR z.return_zscore <= -1.5)
                THEN 'HIGH_VOLUME_SELLOFF'
            WHEN z.vol_zscore >= p.vol_zscore_threshold AND z.volume_ratio >= p.vol_ratio_threshold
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
    CASE WHEN c.anomaly_signal NOT IN ('NORMAL', 'INSUFFICIENT_HISTORY') THEN 1 ELSE 0 END AS is_anomaly
FROM classified AS c
ORDER BY
    c.trade_date DESC,
    is_anomaly DESC,
    ABS(COALESCE(c.vol_zscore, 0.0)) DESC,
    c.ticker ASC;
