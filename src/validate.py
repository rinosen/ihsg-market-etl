"""Automated IDX-aware Data Quality suite separating hard quarantine failures from soft warnings."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

import pandas as pd

from src.config import DataQualityConfig
from src.transform import STANDARD_COLUMNS

logger = logging.getLogger(__name__)
PRICE_COLS = ["open", "high", "low", "close", "adj_close"]


@dataclass
class DataQualityCheck:
    ticker: str
    check_name: str
    status: str  # PASS | INFO | WARNING | FAIL
    affected_rows: int
    details: str


@dataclass
class ValidationReport:
    clean_df: pd.DataFrame
    quarantined_df: pd.DataFrame
    checks: list[DataQualityCheck] = field(default_factory=list)
    rows_input: int = 0

    @property
    def rows_valid(self) -> int:
        return len(self.clean_df)

    @property
    def rows_quarantined(self) -> int:
        return len(self.quarantined_df)

    @property
    def warning_count(self) -> int:
        return sum(c.status == "WARNING" for c in self.checks)

    @property
    def failure_count(self) -> int:
        return sum(c.status == "FAIL" for c in self.checks)


def _sample(values: list[str], limit: int = 5) -> str:
    extra = f" (+{len(values) - limit} more)" if len(values) > limit else ""
    return ", ".join(values[:limit]) + extra


def _quarantine(
    df: pd.DataFrame,
    mask: pd.Series,
    reason: str,
    bucket: list[pd.DataFrame],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    bad = df.loc[mask].copy()
    bad["quarantine_reason"] = reason
    bucket.append(bad)
    return df.loc[~mask], bad


def validate_market_data(df: pd.DataFrame, dq_config: DataQualityConfig) -> ValidationReport:
    """Run 6 DQ checks: duplicates, price/vol sanity, OHLC invariants, zero-vol, IDX gaps, jumps."""
    empty = pd.DataFrame(columns=STANDARD_COLUMNS)
    if df.empty:
        return ValidationReport(
            empty, empty, [DataQualityCheck("ALL", "empty_input", "WARNING", 0, "No records to validate.")], 0
        )

    rows_input = len(df)
    work = df.copy()
    checks: list[DataQualityCheck] = []
    quarantined: list[pd.DataFrame] = []

    def add(ticker: str, name: str, status: str, count: int, details: str) -> None:
        checks.append(DataQualityCheck(ticker, name, status, count, details))

    # 1. Duplicate (ticker, trade_date) — keep latest deterministically before DB upsert.
    dup_mask = work.duplicated(["ticker", "trade_date"], keep="last")
    if (n := int(dup_mask.sum())) > 0:
        samples = [f"{r.ticker}@{r.trade_date}" for r in work.loc[dup_mask, ["ticker", "trade_date"]].itertuples(index=False)]
        add("ALL", "duplicate_records", "WARNING", n, f"Removed {n} duplicates (kept latest): {_sample(samples)}")
        work = work.loc[~dup_mask]
    else:
        add("ALL", "duplicate_records", "PASS", 0, "No duplicate (ticker, trade_date) records.")

    # 2. Hard failure: invalid date, null/<=0 price, negative/null volume, or negative corporate action.
    bad_price_mask = (
        work["trade_date"].isna()
        | (work["trade_date"].astype(str).str.strip() == "")
        | work[PRICE_COLS].isna().any(axis=1)
        | (work[PRICE_COLS] <= 0).any(axis=1)
        | work["volume"].isna()
        | (work["volume"] < 0)
        | (work["dividends"] < 0)
        | (work["stock_splits"] < 0)
    )
    if (n := int(bad_price_mask.sum())) > 0:
        work, bad = _quarantine(work, bad_price_mask, "null_or_nonpositive_price_or_volume", quarantined)
        samples = [f"{r.ticker}@{r.trade_date}" for r in bad[["ticker", "trade_date"]].itertuples(index=False)]
        add("ALL", "null_or_nonpositive_prices", "FAIL", n, f"Quarantined {n} invalid rows: {_sample(samples)}")
    else:
        add("ALL", "null_or_nonpositive_prices", "PASS", 0, "All dates, OHLC prices, and volumes valid.")

    # 3a. Hard OHLC invariant: high < low is impossible -> quarantine.
    bad_hl_mask = work["high"] < work["low"]
    if (n := int(bad_hl_mask.sum())) > 0:
        work, bad = _quarantine(work, bad_hl_mask, "high_less_than_low", quarantined)
        samples = [f"{r.ticker}@{r.trade_date}(H={r.high},L={r.low})" for r in bad[["ticker", "trade_date", "high", "low"]].itertuples(index=False)]
        add("ALL", "ohlc_high_low_invariant", "FAIL", n, f"Quarantined {n} rows with high < low: {_sample(samples)}")
    else:
        add("ALL", "ohlc_high_low_invariant", "PASS", 0, "All rows satisfy high >= low.")

    # 3b. Soft OHLC envelope: Yahoo/IDX auction feeds sometimes put open/close outside [low, high].
    oc_mask = (work["high"] < work[["open", "close"]].max(axis=1)) | (work["low"] > work[["open", "close"]].min(axis=1))
    if (n := int(oc_mask.sum())) > 0:
        samples = [f"{r.ticker}@{r.trade_date}" for r in work.loc[oc_mask, ["ticker", "trade_date"]].itertuples(index=False)]
        add("ALL", "ohlc_envelope_warning", "WARNING", n, f"{n} rows with open/close outside [low, high]: {_sample(samples)}")
    else:
        add("ALL", "ohlc_envelope_warning", "PASS", 0, "All open/close prices fall within [low, high].")

    # 4. Zero-volume days (IDX suspension or feed glitch) — kept; SQL excludes vol=0 from baseline.
    zero_vol = work.loc[work["volume"] == 0]
    if not zero_vol.empty:
        for ticker, grp in zero_vol.groupby("ticker"):
            dates = sorted(grp["trade_date"].tolist())
            add(str(ticker), "zero_volume_days", "WARNING", len(dates), f"{len(dates)} zero-volume day(s): {_sample(dates)}")
    else:
        add("ALL", "zero_volume_days", "PASS", 0, "No zero-volume trading days.")

    if not work.empty:
        # 5. IDX holiday-aware gaps: market-wide closed weekdays -> INFO; single-ticker peer gap -> WARNING/FAIL.
        observed = set(work["trade_date"].unique())
        weekdays = {d.strftime("%Y-%m-%d") for d in pd.bdate_range(min(observed), max(observed))}
        if closed := sorted(weekdays - observed):
            add("ALL", "market_wide_non_trading_weekdays", "INFO", len(closed), f"{len(closed)} IDX holiday weekday(s): {_sample(closed)}")

        gap_found = False
        for ticker, grp in work.groupby("ticker"):
            t_dates = set(grp["trade_date"].unique())
            t_min, t_max = min(t_dates), max(t_dates)
            missing = sorted(d for d in observed if t_min <= d <= t_max and d not in t_dates)
            if missing:
                gap_found = True
                status = "FAIL" if len(missing) > dq_config.max_allowed_ticker_gap_days else "WARNING"
                add(str(ticker), "missing_trading_days", status, len(missing), f"Missing {len(missing)} peer trading day(s): {_sample(missing)}")
        if not gap_found:
            add("ALL", "missing_trading_days", "PASS", 0, "No single-ticker gaps vs IDX peer calendar.")

        # 6. Extreme non-split daily price jumps (contextualized around IDX 20%-35% ARA/ARB caps).
        work = work.sort_values(["ticker", "trade_date"], kind="mergesort").reset_index(drop=True)
        moves = work.groupby("ticker")["close"].pct_change() * 100.0
        jump_mask = (moves.abs() >= dq_config.extreme_daily_return_pct) & (work["stock_splits"] == 0.0)
        if bool(jump_mask.any()):
            jumps = work.loc[jump_mask, ["ticker", "trade_date"]].assign(move=moves.loc[jump_mask])
            for ticker, grp in jumps.groupby("ticker"):
                samples = [f"{r.trade_date}({r.move:+.1f}%)" for r in grp.itertuples(index=False)]
                add(str(ticker), "extreme_price_jumps", "WARNING", len(grp), f"{len(grp)} non-split move(s) >= {dq_config.extreme_daily_return_pct:.1f}%: {_sample(samples)}")
        else:
            add("ALL", "extreme_price_jumps", "PASS", 0, f"No non-split moves >= {dq_config.extreme_daily_return_pct:.1f}%.")

        work["volume"] = work["volume"].round().astype("int64")
        work = work[STANDARD_COLUMNS].reset_index(drop=True)

    quarantined_df = pd.concat(quarantined, ignore_index=True) if quarantined else empty
    report = ValidationReport(work, quarantined_df, checks, rows_input)
    logger.info(
        "DQ done | in=%d valid=%d quarantined=%d warn=%d fail=%d",
        report.rows_input, report.rows_valid, report.rows_quarantined, report.warning_count, report.failure_count,
    )
    return report
