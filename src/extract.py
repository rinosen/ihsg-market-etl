"""Bronze extract layer: fetch IDX (.JK) daily OHLCV via yfinance into strict raw JSON."""

from __future__ import annotations

import json
import logging
import math
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

import pandas as pd
import yfinance as yf

from src.config import TickerConfig, get_wib_timezone

logger = logging.getLogger(__name__)


@dataclass
class ExtractionResult:
    ticker: str
    raw_file_path: Path | None = None
    record_count: int = 0
    error: str | None = None

    @property
    def success(self) -> bool:
        return self.raw_file_path is not None and self.error is None


def _clean_num(val: Any, as_int: bool = False) -> float | int | None:
    """Emit JSON-safe numbers; NaN/Inf become None so `allow_nan=False` stays strict."""
    if val is None or pd.isna(val):
        return None
    num = float(val)
    if not math.isfinite(num):
        return None
    return int(round(num)) if as_int else round(num, 6)


def determine_date_window(
    mode: str,
    latest_trade_date: str | None,
    backfill_days: int,
    overlap_days: int,
    reference_date: date | None = None,
) -> tuple[str, str]:
    """Return inclusive start and exclusive end (+1d because yfinance `end` is exclusive)."""
    ref = reference_date or datetime.now(get_wib_timezone()).date()
    end = ref + timedelta(days=1)
    if mode == "incremental" and latest_trade_date:
        start = date.fromisoformat(latest_trade_date) - timedelta(days=overlap_days)
    else:
        start = ref - timedelta(days=backfill_days)
    return start.isoformat(), end.isoformat()


def _dataframe_to_raw_records(df: pd.DataFrame) -> list[dict[str, Any]]:
    if df is None or df.empty:
        return []
    cols = [c[0] for c in df.columns] if isinstance(df.columns, pd.MultiIndex) else list(df.columns)
    work = df.set_axis(cols, axis=1)
    idx = work.index if isinstance(work.index, pd.DatetimeIndex) else pd.to_datetime(work.index)
    dates = idx.strftime("%Y-%m-%d").tolist()

    def col_vals(name: str, fallback_col: str | None = None, default: Any = None) -> list[Any]:
        if name in work.columns:
            return work[name].tolist()
        if fallback_col and fallback_col in work.columns:
            return work[fallback_col].tolist()
        return [default] * len(work)

    return [
        {
            "trade_date": d,
            "open": _clean_num(o),
            "high": _clean_num(h),
            "low": _clean_num(l),
            "close": _clean_num(c),
            "adj_close": _clean_num(ac),
            "volume": _clean_num(v, as_int=True),
            "dividends": _clean_num(div),
            "stock_splits": _clean_num(spl),
        }
        for d, o, h, l, c, ac, v, div, spl in zip(
            dates,
            col_vals("Open"),
            col_vals("High"),
            col_vals("Low"),
            col_vals("Close"),
            col_vals("Adj Close", fallback_col="Close"),
            col_vals("Volume"),
            col_vals("Dividends", default=0.0),
            col_vals("Stock Splits", default=0.0),
        )
    ]


def extract_ticker_to_json(
    ticker_cfg: TickerConfig,
    raw_data_dir: Path,
    mode: str,
    start_date: str,
    end_date: str,
    ingest_date: str | None = None,
) -> ExtractionResult:
    now_utc = datetime.now(timezone.utc)
    now_wib = now_utc.astimezone(get_wib_timezone())
    part_date = ingest_date or now_wib.date().isoformat()
    logger.info("Extracting %s | mode=%s | %s..%s", ticker_cfg.ticker, mode, start_date, end_date)

    try:
        # auto_adjust=False keeps raw IDR OHLC alongside dividend/split-adjusted adj_close.
        hist = yf.Ticker(ticker_cfg.ticker).history(
            start=start_date, end=end_date, interval="1d", auto_adjust=False, actions=True
        )
        records = _dataframe_to_raw_records(hist)
        if not records:
            return ExtractionResult(ticker_cfg.ticker, error="No rows returned by Yahoo Finance.")

        out_path = raw_data_dir / part_date / f"{ticker_cfg.ticker}.json"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "metadata": {
                "ticker": ticker_cfg.ticker,
                "company_name": ticker_cfg.company_name,
                "sector": ticker_cfg.sector,
                "exchange": "IDX",
                "currency": "IDR",
                "source": "yfinance",
                "mode": mode,
                "ingest_date": part_date,
                "extracted_at_utc": now_utc.isoformat(),
                "extracted_at_wib": now_wib.isoformat(),
                "requested_start": start_date,
                "requested_end": end_date,
                "record_count": len(records),
            },
            "records": records,
        }
        with out_path.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, allow_nan=False)

        logger.info("Saved %d raw records -> %s", len(records), out_path.name)
        return ExtractionResult(ticker_cfg.ticker, raw_file_path=out_path, record_count=len(records))
    except Exception as exc:  # noqa: BLE001 — isolate per-ticker API/network errors
        logger.error("Failed extracting %s: %s", ticker_cfg.ticker, exc)
        return ExtractionResult(ticker_cfg.ticker, error=str(exc))


def extract_watchlist(
    watchlist: Sequence[TickerConfig],
    raw_data_dir: Path,
    mode: str,
    backfill_days: int,
    overlap_days: int,
    latest_dates_by_ticker: dict[str, str] | None = None,
    request_delay_seconds: float = 0.5,
    ingest_date: str | None = None,
) -> list[ExtractionResult]:
    latest_map = latest_dates_by_ticker or {}
    results: list[ExtractionResult] = []
    for i, t in enumerate(watchlist):
        latest_dt = latest_map.get(t.ticker)
        eff_mode = "backfill" if (mode == "incremental" and not latest_dt) else mode
        start, end = determine_date_window(eff_mode, latest_dt, backfill_days, overlap_days)
        results.append(extract_ticker_to_json(t, raw_data_dir, eff_mode, start, end, ingest_date))
        if request_delay_seconds > 0 and i < len(watchlist) - 1:
            time.sleep(request_delay_seconds)
    return results
