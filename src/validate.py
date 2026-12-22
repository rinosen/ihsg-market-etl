"""Automated Data Quality (DQ) validation suite tailored for IDX / IHSG market data.

WHY we distinguish between HARD quarantine failures and SOFT warnings:
  - Hard failures (null/negative prices, `high < low`, negative volume) are
    physically impossible and would corrupt SQL window math or violate DB
    constraints — these rows are quarantined (dropped before loading) and logged
    as `FAIL` in `data_quality_logs`.
  - Soft anomalies (zero-volume days, IDX market holidays, extreme single-day
    jumps near ARA/ARB limits, minor Yahoo OHLC rounding quirks) may represent
    real market events (suspensions, Lebaran holidays, earnings shocks) — these
    are logged as `INFO` or `WARNING` for human review while preserving the data.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

import pandas as pd

from src.config import DataQualityConfig
from src.transform import STANDARD_COLUMNS

logger = logging.getLogger(__name__)


@dataclass
class DataQualityCheck:
    ticker: str
    check_name: str
    status: str  # 'PASS' | 'INFO' | 'WARNING' | 'FAIL'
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
        return sum(1 for c in self.checks if c.status == "WARNING")

    @property
    def failure_count(self) -> int:
        return sum(1 for c in self.checks if c.status == "FAIL")


def _sample_values(values: list[str], limit: int = 5) -> str:
    """Format a compact sample list for readable DQ logs."""
    if not values:
        return ""
    head = values[:limit]
    suffix = f" (+{len(values) - limit} more)" if len(values) > limit else ""
    return ", ".join(head) + suffix


def validate_market_data(
    df: pd.DataFrame,
    dq_config: DataQualityConfig,
) -> ValidationReport:
    """Run all automated data quality checks and split clean vs quarantined rows."""
    if df.empty:
        return ValidationReport(
            clean_df=pd.DataFrame(columns=STANDARD_COLUMNS),
            quarantined_df=pd.DataFrame(columns=STANDARD_COLUMNS),
            checks=[
                DataQualityCheck(
                    ticker="ALL",
                    check_name="empty_input",
                    status="WARNING",
                    affected_rows=0,
                    details="No records provided to validation stage.",
                )
            ],
            rows_input=0,
        )

    rows_input = len(df)
    working = df.copy()
    checks: list[DataQualityCheck] = []
    quarantined_frames: list[pd.DataFrame] = []

    # -------------------------------------------------------------------------
    # Check 1: Duplicate `(ticker, trade_date)` records
    # -------------------------------------------------------------------------
    # WHY: Even though SQLite enforces PRIMARY KEY (ticker, trade_date), catching
    # duplicates in Python exposes upstream feed issues and lets us deterministically
    # keep the latest record before touching the database.
    dup_mask = working.duplicated(subset=["ticker", "trade_date"], keep="last")
    dup_count = int(dup_mask.sum())
    if dup_count > 0:
        dup_samples = [
            f"{row.ticker}@{row.trade_date}"
            for row in working.loc[dup_mask, ["ticker", "trade_date"]].itertuples(index=False)
        ]
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="duplicate_records",
                status="WARNING",
                affected_rows=dup_count,
                details=(
                    f"Removed {dup_count} duplicate (ticker, trade_date) rows "
                    f"(kept latest): {_sample_values(dup_samples)}"
                ),
            )
        )
        working = working.loc[~dup_mask].copy()
    else:
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="duplicate_records",
                status="PASS",
                affected_rows=0,
                details="No duplicate (ticker, trade_date) records found.",
            )
        )

    # -------------------------------------------------------------------------
    # Check 2: Null or non-positive prices, invalid dates, negative volume
    # -------------------------------------------------------------------------
    price_cols = ["open", "high", "low", "close", "adj_close"]
    invalid_date_mask = working["trade_date"].isna() | (working["trade_date"].astype(str).str.strip() == "")
    null_price_mask = working[price_cols].isna().any(axis=1)
    nonpos_price_mask = (working[price_cols] <= 0).any(axis=1)
    bad_volume_mask = working["volume"].isna() | (working["volume"] < 0)
    bad_action_mask = (working["dividends"] < 0) | (working["stock_splits"] < 0)

    hard_price_mask = (
        invalid_date_mask
        | null_price_mask
        | nonpos_price_mask
        | bad_volume_mask
        | bad_action_mask
    )
    hard_price_count = int(hard_price_mask.sum())
    if hard_price_count > 0:
        bad_rows = working.loc[hard_price_mask].copy()
        bad_rows["quarantine_reason"] = "null_or_nonpositive_price_or_volume"
        quarantined_frames.append(bad_rows)
        samples = [
            f"{row.ticker}@{row.trade_date}"
            for row in bad_rows[["ticker", "trade_date"]].itertuples(index=False)
        ]
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="null_or_nonpositive_prices",
                status="FAIL",
                affected_rows=hard_price_count,
                details=(
                    f"Quarantined {hard_price_count} rows with null/invalid date, "
                    f"price <= 0, or negative/null volume: {_sample_values(samples)}"
                ),
            )
        )
        working = working.loc[~hard_price_mask].copy()
    else:
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="null_or_nonpositive_prices",
                status="PASS",
                affected_rows=0,
                details="All rows have valid dates, positive OHLC/adj_close prices, and non-negative volume.",
            )
        )

    # -------------------------------------------------------------------------
    # Check 3: OHLC relationship invariants
    # -------------------------------------------------------------------------
    # Hard rule: `high < low` is mathematically impossible -> quarantine.
    # Soft rule: Yahoo Finance occasionally reports `open` or `close` slightly
    # outside `[low, high]` due to IDX opening auction / feed rounding -> log WARNING.
    impossible_hl_mask = working["high"] < working["low"]
    impossible_hl_count = int(impossible_hl_mask.sum())
    if impossible_hl_count > 0:
        bad_hl = working.loc[impossible_hl_mask].copy()
        bad_hl["quarantine_reason"] = "high_less_than_low"
        quarantined_frames.append(bad_hl)
        samples = [
            f"{r.ticker}@{r.trade_date}(H={r.high},L={r.low})"
            for r in bad_hl[["ticker", "trade_date", "high", "low"]].itertuples(index=False)
        ]
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="ohlc_high_low_invariant",
                status="FAIL",
                affected_rows=impossible_hl_count,
                details=f"Quarantined {impossible_hl_count} rows with high < low: {_sample_values(samples)}",
            )
        )
        working = working.loc[~impossible_hl_mask].copy()
    else:
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="ohlc_high_low_invariant",
                status="PASS",
                affected_rows=0,
                details="All rows satisfy high >= low.",
            )
        )

    oc_outside_mask = (
        (working["high"] < working[["open", "close"]].max(axis=1))
        | (working["low"] > working[["open", "close"]].min(axis=1))
    )
    oc_outside_count = int(oc_outside_mask.sum())
    if oc_outside_count > 0:
        samples = [
            f"{r.ticker}@{r.trade_date}"
            for r in working.loc[oc_outside_mask, ["ticker", "trade_date"]].itertuples(index=False)
        ]
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="ohlc_envelope_warning",
                status="WARNING",
                affected_rows=oc_outside_count,
                details=(
                    f"{oc_outside_count} rows have open/close slightly outside [low, high] "
                    f"(common Yahoo/IDX auction feed quirk; kept for audit): {_sample_values(samples)}"
                ),
            )
        )
    else:
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="ohlc_envelope_warning",
                status="PASS",
                affected_rows=0,
                details="All open/close prices fall cleanly within [low, high].",
            )
        )

    # -------------------------------------------------------------------------
    # Check 4: Zero-volume trading days
    # -------------------------------------------------------------------------
    # WHY: On IDX, zero volume can indicate stock suspension, illiquid trading,
    # or an incomplete Yahoo Finance candle. We keep the row in Silver (with a
    # WARNING) and exclude `volume = 0` from rolling volume baselines in SQL.
    zero_vol_df = working.loc[working["volume"] == 0]
    if not zero_vol_df.empty:
        for ticker, group in zero_vol_df.groupby("ticker"):
            dates = sorted(group["trade_date"].tolist())
            checks.append(
                DataQualityCheck(
                    ticker=str(ticker),
                    check_name="zero_volume_days",
                    status="WARNING",
                    affected_rows=len(dates),
                    details=(
                        f"{len(dates)} zero-volume day(s) detected (possible IDX suspension "
                        f"or upstream feed glitch): {_sample_values(dates)}"
                    ),
                )
            )
    else:
        checks.append(
            DataQualityCheck(
                ticker="ALL",
                check_name="zero_volume_days",
                status="PASS",
                affected_rows=0,
                details="No zero-volume trading days detected.",
            )
        )

    # -------------------------------------------------------------------------
    # Check 5: Missing trading days (IDX holiday-aware)
    # -------------------------------------------------------------------------
    # WHY peer-calendar comparison is critical for Indonesia (IDX):
    #   Indonesia has frequent multi-day weekday holidays (Lebaran / Idul Fitri,
    #   Cuti Bersama, Nyepi, Waisak). Treating every missing weekday as an error
    #   would spam false alarms. Instead, we:
    #     (a) Flag weekdays where NO IDX stock traded as INFO (market holidays).
    #     (b) Flag dates where peer IDX stocks DID trade, but one specific ticker
    #         is missing, as WARNING (true single-ticker gap or suspension!).
    if not working.empty:
        all_observed_dates = set(working["trade_date"].unique())
        global_min = pd.to_datetime(min(all_observed_dates))
        global_max = pd.to_datetime(max(all_observed_dates))
        all_weekdays = {d.strftime("%Y-%m-%d") for d in pd.bdate_range(global_min, global_max)}
        market_wide_closed = sorted(all_weekdays - all_observed_dates)

        if market_wide_closed:
            checks.append(
                DataQualityCheck(
                    ticker="ALL",
                    check_name="market_wide_non_trading_weekdays",
                    status="INFO",
                    affected_rows=len(market_wide_closed),
                    details=(
                        f"{len(market_wide_closed)} weekday(s) had no trading across all "
                        f"tracked IDX stocks (likely Indonesian public holidays / Cuti Bersama): "
                        f"{_sample_values(market_wide_closed)}"
                    ),
                )
            )

        ticker_gap_found = False
        for ticker, group in working.groupby("ticker"):
            ticker_dates = set(group["trade_date"].unique())
            t_min, t_max = min(ticker_dates), max(ticker_dates)
            expected_peer_dates = {d for d in all_observed_dates if t_min <= d <= t_max}
            missing_peer_dates = sorted(expected_peer_dates - ticker_dates)

            if missing_peer_dates:
                ticker_gap_found = True
                # Escalate to FAIL when a ticker misses more peer-trading days than allowed.
                status = (
                    "FAIL"
                    if len(missing_peer_dates) > dq_config.max_allowed_ticker_gap_days
                    else "WARNING"
                )
                checks.append(
                    DataQualityCheck(
                        ticker=str(ticker),
                        check_name="missing_trading_days",
                        status=status,
                        affected_rows=len(missing_peer_dates),
                        details=(
                            f"Missing {len(missing_peer_dates)} IDX trading day(s) when peer "
                            f"stocks traded (possible suspension or Yahoo gap): "
                            f"{_sample_values(missing_peer_dates)}"
                        ),
                    )
                )

        if not ticker_gap_found:
            checks.append(
                DataQualityCheck(
                    ticker="ALL",
                    check_name="missing_trading_days",
                    status="PASS",
                    affected_rows=0,
                    details="No unexpected single-ticker trading day gaps compared to IDX peer calendar.",
                )
            )

    # -------------------------------------------------------------------------
    # Check 6: Extreme single-day price jumps (IDX ARA/ARB context)
    # -------------------------------------------------------------------------
    # WHY: IDX enforces Auto Rejection (ARA/ARB) daily caps (20%-35% by price tier).
    # A jump exceeding the threshold on a non-split day is either an extreme
    # market event or an upstream corporate-action/data glitch worth auditing.
    if not working.empty:
        working = working.sort_values(["ticker", "trade_date"], kind="mergesort").reset_index(drop=True)
        pct_moves = working.groupby("ticker")["close"].pct_change() * 100.0
        extreme_mask = (
            pct_moves.abs() >= dq_config.extreme_daily_return_pct
        ) & (working["stock_splits"] == 0.0)

        if bool(extreme_mask.any()):
            extreme_rows = working.loc[extreme_mask].copy()
            extreme_rows["daily_move_pct"] = pct_moves.loc[extreme_mask]
            for ticker, group in extreme_rows.groupby("ticker"):
                samples = [
                    f"{r.trade_date}({r.daily_move_pct:+.1f}%)"
                    for r in group[["trade_date", "daily_move_pct"]].itertuples(index=False)
                ]
                checks.append(
                    DataQualityCheck(
                        ticker=str(ticker),
                        check_name="extreme_price_jumps",
                        status="WARNING",
                        affected_rows=len(group),
                        details=(
                            f"{len(group)} non-split day(s) with |daily return| >= "
                            f"{dq_config.extreme_daily_return_pct:.1f}%: {_sample_values(samples)}"
                        ),
                    )
                )
        else:
            checks.append(
                DataQualityCheck(
                    ticker="ALL",
                    check_name="extreme_price_jumps",
                    status="PASS",
                    affected_rows=0,
                    details=(
                        f"No non-split single-day price moves >= "
                        f"{dq_config.extreme_daily_return_pct:.1f}% detected."
                    ),
                )
            )

    # Finalize clean DataFrame types for database insertion.
    if not working.empty:
        working["volume"] = working["volume"].round().astype("int64")
        working = working[STANDARD_COLUMNS].reset_index(drop=True)

    quarantined_df = (
        pd.concat(quarantined_frames, ignore_index=True)
        if quarantined_frames
        else pd.DataFrame(columns=STANDARD_COLUMNS)
    )

    report = ValidationReport(
        clean_df=working,
        quarantined_df=quarantined_df,
        checks=checks,
        rows_input=rows_input,
    )

    logger.info(
        "Validation complete | input=%d | valid=%d | quarantined=%d | warnings=%d | failures=%d",
        report.rows_input,
        report.rows_valid,
        report.rows_quarantined,
        report.warning_count,
        report.failure_count,
    )
    return report
