"""Offline unit tests verifying transform, DQ rules, upsert idempotency, and SQL math.

Run locally from the project root:
    pytest -v

WHY these tests run completely offline (no Yahoo Finance network calls):
  - Deterministic tests verify our engineering logic in <1 second without
    flaky external API dependencies.
"""

from __future__ import annotations

import json
import math
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from src.config import AnomalyConfig, DataQualityConfig, PROJECT_ROOT, TickerConfig
from src.db import MarketDatabase
from src.transform import transform_raw_files
from src.validate import validate_market_data


def _write_raw_json(path: Path, ticker: str, records: list[dict]) -> Path:
    payload = {
        "metadata": {
            "ticker": ticker,
            "source": "yfinance",
            "ingest_date": "2026-12-22",
            "record_count": len(records),
        },
        "records": records,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def test_transform_raw_json_normalizes_schema_and_lineage(tmp_path: Path) -> None:
    raw_file = _write_raw_json(
        tmp_path / "data" / "raw" / "2026-12-22" / "BBCA.JK.json",
        ticker="bbca.jk",
        records=[
            {
                "trade_date": "2026-12-19",
                "open": 9800,
                "high": 9900,
                "low": 9750,
                "close": 9850,
                "adj_close": None,  # Should gracefully fall back to `close`
                "volume": 50000000,
            }
        ],
    )

    df = transform_raw_files([raw_file], project_root=tmp_path)
    assert len(df) == 1
    assert df.loc[0, "ticker"] == "BBCA.JK"
    assert df.loc[0, "adj_close"] == 9850.0
    assert df.loc[0, "dividends"] == 0.0
    assert df.loc[0, "raw_file_path"] == "data/raw/2026-12-22/BBCA.JK.json"


def test_validate_catches_duplicates_bad_prices_ohlc_gaps_and_jumps() -> None:
    rows = [
        # Valid baseline rows for BBCA.JK
        ("BBCA.JK", "2026-11-02", 9000, 9100, 8950, 9050, 9050, 50_000_000, 0.0, 0.0, "yfinance", "a.json"),
        ("BBCA.JK", "2026-11-03", 9050, 9200, 9000, 9150, 9150, 55_000_000, 0.0, 0.0, "yfinance", "a.json"),
        # Duplicate (BBCA.JK, 2026-11-03) -> should be deduplicated (keep latest)
        ("BBCA.JK", "2026-11-03", 9050, 9200, 9000, 9175, 9175, 56_000_000, 0.0, 0.0, "yfinance", "a.json"),
        # Zero-volume day -> WARNING, kept in clean_df
        ("BBCA.JK", "2026-11-04", 9175, 9200, 9100, 9175, 9175, 0, 0.0, 0.0, "yfinance", "a.json"),
        # Extreme non-split jump (+30.8%) -> WARNING
        ("BBCA.JK", "2026-11-05", 11800, 12100, 11700, 12000, 12000, 90_000_000, 0.0, 0.0, "yfinance", "a.json"),
        # Hard failure: negative close -> quarantined
        ("BBCA.JK", "2026-11-06", 9000, 9100, 8900, -50, -50, 10_000_000, 0.0, 0.0, "yfinance", "a.json"),
        # Hard failure: high < low -> quarantined
        ("BBCA.JK", "2026-11-09", 9000, 8800, 9100, 9000, 9000, 10_000_000, 0.0, 0.0, "yfinance", "a.json"),
        # Peer ticker BBRI.JK trades on Nov 2, 3, 5 — intentionally missing Nov 4 (peer gap!)
        ("BBRI.JK", "2026-11-02", 4500, 4550, 4480, 4520, 4520, 80_000_000, 0.0, 0.0, "yfinance", "b.json"),
        ("BBRI.JK", "2026-11-03", 4520, 4580, 4500, 4560, 4560, 82_000_000, 0.0, 0.0, "yfinance", "b.json"),
        ("BBRI.JK", "2026-11-05", 4560, 4600, 4530, 4590, 4590, 85_000_000, 0.0, 0.0, "yfinance", "b.json"),
    ]
    cols = [
        "ticker", "trade_date", "open", "high", "low", "close", "adj_close",
        "volume", "dividends", "stock_splits", "source", "raw_file_path",
    ]
    df = pd.DataFrame(rows, columns=cols)

    report = validate_market_data(
        df,
        DataQualityConfig(extreme_daily_return_pct=25.0, max_allowed_ticker_gap_days=3),
    )

    # 10 input rows - 1 duplicate - 2 quarantined hard failures = 7 valid rows
    assert report.rows_valid == 7
    assert report.rows_quarantined == 2

    check_map = {(c.check_name, c.ticker): c for c in report.checks}
    assert check_map[("duplicate_records", "ALL")].status == "WARNING"
    assert check_map[("null_or_nonpositive_prices", "ALL")].status == "FAIL"
    assert check_map[("ohlc_high_low_invariant", "ALL")].status == "FAIL"
    assert check_map[("zero_volume_days", "BBCA.JK")].status == "WARNING"
    assert check_map[("missing_trading_days", "BBRI.JK")].status == "WARNING"
    assert check_map[("extreme_price_jumps", "BBCA.JK")].status == "WARNING"


def test_sqlite_upsert_idempotency_creates_zero_duplicates(tmp_path: Path) -> None:
    db = MarketDatabase(db_path=tmp_path / "test.db", sql_dir=PROJECT_ROOT / "sql")
    db.initialize_schema()
    db.upsert_tickers([TickerConfig("BBCA.JK", "Bank Central Asia Tbk", "Financials")])

    df = pd.DataFrame(
        [
            {
                "ticker": "BBCA.JK",
                "trade_date": "2026-11-02",
                "open": 9800.0,
                "high": 9900.0,
                "low": 9750.0,
                "close": 9850.0,
                "adj_close": 9850.0,
                "volume": 50_000_000,
                "dividends": 0.0,
                "stock_splits": 0.0,
                "source": "yfinance",
                "raw_file_path": "data/raw/2026-11-02/BBCA.JK.json",
            },
            {
                "ticker": "BBCA.JK",
                "trade_date": "2026-11-03",
                "open": 9850.0,
                "high": 9950.0,
                "low": 9800.0,
                "close": 9900.0,
                "adj_close": 9900.0,
                "volume": 52_000_000,
                "dividends": 0.0,
                "stock_splits": 0.0,
                "source": "yfinance",
                "raw_file_path": "data/raw/2026-11-03/BBCA.JK.json",
            },
        ]
    )

    processed_1, net_new_1 = db.upsert_ohlcv(df)
    assert processed_1 == 2
    assert net_new_1 == 2
    assert db.get_total_ohlcv_rows() == 2

    # Re-run identical batch -> must be 100% idempotent (0 net new rows)
    processed_2, net_new_2 = db.upsert_ohlcv(df)
    assert processed_2 == 2
    assert net_new_2 == 0
    assert db.get_total_ohlcv_rows() == 2

    # Re-run with revised closing price -> updates in-place without duplicating
    revised = df.copy()
    revised.loc[1, "close"] = 9925.0
    _, net_new_3 = db.upsert_ohlcv(revised)
    assert net_new_3 == 0
    assert db.get_total_ohlcv_rows() == 2
    summary = db.query_market_summary()
    assert float(summary.loc[0, "latest_close"]) == 9925.0


def test_sql_window_function_excludes_current_day_and_flags_breakout(tmp_path: Path) -> None:
    db = MarketDatabase(db_path=tmp_path / "analytics.db", sql_dir=PROJECT_ROOT / "sql")
    db.initialize_schema()
    db.upsert_tickers([TickerConfig("BBCA.JK", "Bank Central Asia Tbk", "Financials")])

    # Build 22 trading days:
    #   - Days 1..21 establish a clean 20-day baseline (alternating 10M / 12M volume
    #     and tiny alternating close prices 10,000 / 10,050).
    #   - Day 22 delivers a massive 50M volume spike + 4.0% breakout close!
    start_dt = date(2026, 9, 1)
    rows = []
    trading_dates = []
    cursor = start_dt
    while len(trading_dates) < 22:
        if cursor.weekday() < 5:
            trading_dates.append(cursor.isoformat())
        cursor += timedelta(days=1)

    for i, d_str in enumerate(trading_dates):
        if i < 21:
            close_px = 10000.0 if i % 2 == 0 else 10050.0
            vol = 10_000_000 if i % 2 == 1 else 12_000_000
        else:
            # Previous day (i=20, even) closed at 10,000 -> 10,400 is exactly +4.0%
            close_px = 10400.0
            vol = 50_000_000

        rows.append(
            {
                "ticker": "BBCA.JK",
                "trade_date": d_str,
                "open": close_px,
                "high": close_px + 25.0,
                "low": close_px - 25.0,
                "close": close_px,
                "adj_close": close_px,
                "volume": vol,
                "dividends": 0.0,
                "stock_splits": 0.0,
                "source": "yfinance",
                "raw_file_path": "synthetic.json",
            }
        )

    db.upsert_ohlcv(pd.DataFrame(rows))

    cfg = AnomalyConfig(
        min_baseline_days=20,
        volume_zscore_threshold=2.0,
        volume_ratio_threshold=2.0,
        price_zscore_threshold=2.5,
        breakout_return_pct=2.0,
    )
    result = db.query_anomalies(cfg).sort_values("trade_date", ascending=True).reset_index(drop=True)

    # First 20 days cannot form a full 20-day preceding window
    assert (result.loc[:19, "anomaly_signal"] == "INSUFFICIENT_HISTORY").all()

    # Day 22 (index 21): preceding 20 days are indices 1..20 (10x 10M, 10x 12M -> avg = 11M)
    spike_row = result.loc[21]
    expected_std = math.sqrt(20 / 19) * 1_000_000.0
    expected_z = round((50_000_000.0 - 11_000_000.0) / expected_std, 2)

    assert float(spike_row["rolling_avg_vol_20d"]) == 11_000_000.0
    assert float(spike_row["volume_ratio"]) == round(50_000_000.0 / 11_000_000.0, 2)
    assert float(spike_row["vol_zscore"]) == expected_z
    assert float(spike_row["daily_return_pct"]) == 4.0
    assert pd.notna(spike_row["return_zscore"])
    assert spike_row["anomaly_signal"] == "UNUSUAL_VOLUME_BREAKOUT"
    assert int(spike_row["is_anomaly"]) == 1
