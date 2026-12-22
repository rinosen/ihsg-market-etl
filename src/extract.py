"""Extract layer (Bronze): fetch public IDX (.JK) OHLCV data and land raw JSON files.

WHY we land raw JSON files before transforming into SQLite:
  1. Separation of concerns: if a downstream transformation bug occurs, we can
     replay `data/raw/YYYY-MM-DD/*.json` without re-querying Yahoo Finance.
  2. Auditability: preserves the exact upstream payload (including any anomalies
     like zero-volume days or nulls) so Data Quality checks inspect true source data.
  3. Resilience: mirrors real-world Bronze/Silver/Gold lakehouse architectures
     (S3/GCS JSON landing zone -> curated warehouse tables).
"""

from __future__ import annotations

import json
import logging
import math
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional, Sequence

import pandas as pd
import yfinance as yf

from src.config import TickerConfig, get_wib_timezone

logger = logging.getLogger(__name__)


@dataclass
class ExtractionResult:
    ticker: str
    success: bool
    raw_file_path: Optional[Path]
    record_count: int
    start_date: str
    end_date: str
    error: Optional[str] = None


def _sanitize_json_number(value: Any, as_int: bool = False) -> Optional[float | int]:
    """Convert pandas/numpy scalars into strict RFC-8259 JSON-safe numbers.

    WHY: Python's `json.dump` writes non-standard `NaN`/`Infinity` literals by
    default, which break strict JSON parsers (PostgreSQL JSONB, jq, browsers).
    Converting invalid/missing floats to `None` emits clean JSON `null` values
    that our downstream validation layer can explicitly detect and log.
    """
    if value is None or pd.isna(value):
        return None
    numeric = float(value)
    if not math.isfinite(numeric):
        return None
    return int(round(numeric)) if as_int else round(numeric, 6)


def determine_date_window(
    mode: str,
    latest_trade_date: Optional[str],
    backfill_days: int,
    overlap_days: int,
    reference_date: Optional[date] = None,
) -> tuple[str, str]:
    """Compute inclusive `start_date` and exclusive `end_date` for yfinance.

    WHY `end_date = today + 1 day`:
      `yfinance`'s `end` parameter is exclusive (`end='2026-05-10'` only returns
      candles through `2026-05-09`). Adding 1 day ensures today's closed IDX
      candle is included when running after 16:00 WIB.

    WHY `incremental` overlaps by a few days:
      Upstream feeds occasionally revise recent closing volumes or dividend-adjusted
      prices (`adj_close`). Re-fetching a small overlap window and relying on our
      idempotent SQL UPSERT guarantees fresh, duplicate-free data.
    """
    ref_date = reference_date or datetime.now(get_wib_timezone()).date()
    end_date = ref_date + timedelta(days=1)

    if mode == "incremental" and latest_trade_date:
        last_dt = date.fromisoformat(latest_trade_date)
        start_date = last_dt - timedelta(days=overlap_days)
    else:
        # Either explicit backfill OR a newly added ticker with no history yet.
        start_date = ref_date - timedelta(days=backfill_days)

    return start_date.isoformat(), end_date.isoformat()


def _dataframe_to_raw_records(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert a yfinance history DataFrame into JSON-serializable row dicts."""
    if df is None or df.empty:
        return []

    working = df.copy()

    # Defensive guard: newer yfinance versions can return MultiIndex columns
    # in certain call patterns; flatten safely to the first level if encountered.
    if isinstance(working.columns, pd.MultiIndex):
        working.columns = [col[0] for col in working.columns]

    # Ensure index is DatetimeIndex so formatting strips exchange tz cleanly.
    if not isinstance(working.index, pd.DatetimeIndex):
        working.index = pd.to_datetime(working.index)

    has_adj_close = "Adj Close" in working.columns
    has_dividends = "Dividends" in working.columns
    has_splits = "Stock Splits" in working.columns

    records: list[dict[str, Any]] = []
    for idx, row in working.iterrows():
        trade_date_str = idx.strftime("%Y-%m-%d")
        adj_close_val = row["Adj Close"] if has_adj_close else row.get("Close")

        records.append(
            {
                "trade_date": trade_date_str,
                "open": _sanitize_json_number(row.get("Open")),
                "high": _sanitize_json_number(row.get("High")),
                "low": _sanitize_json_number(row.get("Low")),
                "close": _sanitize_json_number(row.get("Close")),
                "adj_close": _sanitize_json_number(adj_close_val),
                "volume": _sanitize_json_number(row.get("Volume"), as_int=True),
                "dividends": _sanitize_json_number(
                    row.get("Dividends") if has_dividends else 0.0
                ),
                "stock_splits": _sanitize_json_number(
                    row.get("Stock Splits") if has_splits else 0.0
                ),
            }
        )

    return records


def extract_ticker_to_json(
    ticker_cfg: TickerConfig,
    raw_data_dir: Path,
    mode: str,
    start_date: str,
    end_date: str,
    ingest_date: Optional[str] = None,
) -> ExtractionResult:
    """Fetch daily OHLCV history for one `.JK` ticker and save as raw JSON."""
    now_utc = datetime.now(timezone.utc)
    now_wib = now_utc.astimezone(get_wib_timezone())
    partition_date = ingest_date or now_wib.date().isoformat()

    logger.info(
        "Extracting %s (%s) | mode=%s | window=%s -> %s",
        ticker_cfg.ticker,
        ticker_cfg.company_name,
        mode,
        start_date,
        end_date,
    )

    try:
        # `auto_adjust=False` preserves both unadjusted IDR trading prices
        # (`open/high/low/close`) AND dividend/split-adjusted `adj_close`.
        yf_ticker = yf.Ticker(ticker_cfg.ticker)
        hist_df = yf_ticker.history(
            start=start_date,
            end=end_date,
            interval="1d",
            auto_adjust=False,
            actions=True,
        )

        records = _dataframe_to_raw_records(hist_df)
        if not records:
            return ExtractionResult(
                ticker=ticker_cfg.ticker,
                success=False,
                raw_file_path=None,
                record_count=0,
                start_date=start_date,
                end_date=end_date,
                error="No rows returned by Yahoo Finance for requested window.",
            )

        partition_dir = raw_data_dir / partition_date
        partition_dir.mkdir(parents=True, exist_ok=True)
        output_path = partition_dir / f"{ticker_cfg.ticker}.json"

        payload = {
            "metadata": {
                "ticker": ticker_cfg.ticker,
                "company_name": ticker_cfg.company_name,
                "sector": ticker_cfg.sector,
                "exchange": "IDX",
                "currency": "IDR",
                "source": "yfinance",
                "mode": mode,
                "ingest_date": partition_date,
                "extracted_at_utc": now_utc.isoformat(),
                "extracted_at_wib": now_wib.isoformat(),
                "requested_start": start_date,
                "requested_end": end_date,
                "record_count": len(records),
            },
            "records": records,
        }

        # `allow_nan=False` enforces strict JSON compliance at write time.
        with output_path.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, allow_nan=False)

        logger.info(
            "Saved %d raw records for %s -> %s",
            len(records),
            ticker_cfg.ticker,
            output_path.name,
        )
        return ExtractionResult(
            ticker=ticker_cfg.ticker,
            success=True,
            raw_file_path=output_path,
            record_count=len(records),
            start_date=start_date,
            end_date=end_date,
        )

    except Exception as exc:  # noqa: BLE001 — isolate per-ticker network/API errors
        logger.error("Failed extracting %s: %s", ticker_cfg.ticker, exc)
        return ExtractionResult(
            ticker=ticker_cfg.ticker,
            success=False,
            raw_file_path=None,
            record_count=0,
            start_date=start_date,
            end_date=end_date,
            error=str(exc),
        )


def extract_watchlist(
    watchlist: Sequence[TickerConfig],
    raw_data_dir: Path,
    mode: str,
    backfill_days: int,
    overlap_days: int,
    latest_dates_by_ticker: Optional[dict[str, str]] = None,
    request_delay_seconds: float = 0.5,
    ingest_date: Optional[str] = None,
) -> list[ExtractionResult]:
    """Extract all configured tickers to the Bronze JSON directory."""
    latest_map = latest_dates_by_ticker or {}
    results: list[ExtractionResult] = []

    for index, ticker_cfg in enumerate(watchlist):
        latest_dt = latest_map.get(ticker_cfg.ticker)
        effective_mode = mode
        if mode == "incremental" and not latest_dt:
            logger.info(
                "%s has no existing rows in DB; auto-upgrading to backfill (%d days).",
                ticker_cfg.ticker,
                backfill_days,
            )
            effective_mode = "backfill"

        start_date, end_date = determine_date_window(
            mode=effective_mode,
            latest_trade_date=latest_dt,
            backfill_days=backfill_days,
            overlap_days=overlap_days,
        )

        result = extract_ticker_to_json(
            ticker_cfg=ticker_cfg,
            raw_data_dir=raw_data_dir,
            mode=effective_mode,
            start_date=start_date,
            end_date=end_date,
            ingest_date=ingest_date,
        )
        results.append(result)

        # Polite throttling between consecutive public API requests.
        if request_delay_seconds > 0 and index < len(watchlist) - 1:
            time.sleep(request_delay_seconds)

    return results
