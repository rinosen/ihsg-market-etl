"""Single CLI entry point orchestrating the end-to-end IHSG ETL pipeline.

Usage examples (from project root):
    python -m src.run_pipeline --mode backfill
    python -m src.run_pipeline --mode incremental
    python -m src.run_pipeline --mode backfill --days 180 --tickers BBCA.JK,BBRI.JK
    python -m src.run_pipeline --mode replay --ingest-date 2026-12-22

WHY a single orchestration entry point:
  - Scheduling tools (GitHub Actions, Windows Task Scheduler, cron, Airflow)
    only need to invoke one deterministic command with exit code 0 on success
    and non-zero on fatal failure.
  - Every run creates an auditable `etl_runs` record and persists all automated
    data quality checks to `data_quality_logs`.
"""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from pathlib import Path
from typing import Optional

import pandas as pd

from src.config import AppConfig, TickerConfig, load_config
from src.db import MarketDatabase
from src.extract import extract_watchlist
from src.transform import transform_raw_files
from src.validate import DataQualityCheck, validate_market_data


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def _select_watchlist(
    config: AppConfig,
    tickers_arg: Optional[str],
) -> list[TickerConfig]:
    """Filter watchlist by optional `--tickers` CLI flag.

    If a user passes a valid `.JK` ticker not yet listed in `settings.yaml`,
    create a fallback `TickerConfig` so the foreign key in `dim_tickers` still
    succeeds cleanly.
    """
    if not tickers_arg:
        return list(config.watchlist)

    by_symbol = {t.ticker: t for t in config.watchlist}
    selected: list[TickerConfig] = []
    for raw_symbol in tickers_arg.split(","):
        symbol = raw_symbol.strip().upper()
        if not symbol:
            continue
        selected.append(
            by_symbol.get(
                symbol,
                TickerConfig(ticker=symbol, company_name=symbol, sector="Unclassified"),
            )
        )
    return selected


def _discover_replay_files(
    raw_data_dir: Path,
    ingest_date: Optional[str],
    allowed_tickers: set[str],
) -> list[Path]:
    """Find Bronze JSON files for `--mode replay` without calling Yahoo Finance."""
    if not raw_data_dir.exists():
        return []

    if ingest_date:
        target_dir = raw_data_dir / ingest_date
    else:
        date_dirs = sorted(
            [p for p in raw_data_dir.iterdir() if p.is_dir()],
            reverse=True,
        )
        if not date_dirs:
            return []
        target_dir = date_dirs[0]

    if not target_dir.exists():
        return []

    files = sorted(target_dir.glob("*.json"))
    if allowed_tickers:
        files = [f for f in files if f.stem.upper() in allowed_tickers]
    return files


def _print_run_summary(
    run_id: str,
    mode: str,
    status: str,
    rows_extracted: int,
    rows_valid: int,
    rows_quarantined: int,
    rows_upserted: int,
    net_new_rows: int,
    total_db_rows: int,
    checks: list[DataQualityCheck],
    db: MarketDatabase,
    config: AppConfig,
) -> None:
    """Print an easy-to-read summary report to the terminal."""
    print("\n" + "=" * 78)
    print(f"  IHSG ETL PIPELINE SUMMARY | run_id={run_id}")
    print("=" * 78)
    print(f"  Mode              : {mode}")
    print(f"  Final Status      : {status}")
    print(f"  Rows Extracted    : {rows_extracted:,}")
    print(f"  Rows Validated    : {rows_valid:,} (Quarantined: {rows_quarantined:,})")
    print(
        f"  Rows Upserted     : {rows_upserted:,} "
        f"(Net New Inserted: {net_new_rows:,} | Total in DB: {total_db_rows:,})"
    )

    print("\n  Automated Data Quality Checks:")
    for chk in checks:
        print(
            f"    [{chk.status:<7}] {chk.ticker:<9} | {chk.check_name:<32} | "
            f"rows={chk.affected_rows:<4} | {chk.details}"
        )

    # Preview latest detected anomalies from our analytical SQL query.
    if total_db_rows > 0:
        anomalies_df = db.query_anomalies(config.anomaly_detection)
        flagged = anomalies_df.loc[anomalies_df["is_anomaly"] == 1]
        latest_date = anomalies_df["trade_date"].max() if not anomalies_df.empty else "N/A"
        latest_flagged = flagged.loc[flagged["trade_date"] == latest_date]

        print(f"\n  Analytical SQL Preview (Latest IDX Trade Date: {latest_date}):")
        print(
            f"    Total anomalies in DB: {len(flagged):,} | "
            f"Anomalies on {latest_date}: {len(latest_flagged):,}"
        )
        if not flagged.empty:
            preview = flagged.head(5)
            for row in preview.itertuples(index=False):
                ret_str = f"{row.daily_return_pct:+.2f}%" if pd.notna(row.daily_return_pct) else "N/A"
                vr_str = f"{row.volume_ratio:.2f}x" if pd.notna(row.volume_ratio) else "N/A"
                vz_str = f"{row.vol_zscore:+.2f}" if pd.notna(row.vol_zscore) else "N/A"
                print(
                    f"    - {row.trade_date} | {row.ticker:<8} | Close Rp {row.close:,.0f} ({ret_str}) | "
                    f"Vol {vr_str} (Z={vz_str}) -> {row.anomaly_signal}"
                )
    print("=" * 78 + "\n")


def run_pipeline(
    mode: str = "incremental",
    days_override: Optional[int] = None,
    tickers_arg: Optional[str] = None,
    ingest_date: Optional[str] = None,
    config_path: Optional[Path] = None,
) -> int:
    """Execute the full Extract -> Transform -> Validate -> Load pipeline."""
    logger = logging.getLogger("src.run_pipeline")
    config = load_config(config_path)
    watchlist = _select_watchlist(config, tickers_arg)
    if not watchlist:
        logger.error("No valid tickers selected.")
        return 1

    db = MarketDatabase(config.database_path, config.sql_dir)
    db.initialize_schema()
    db.upsert_tickers(watchlist)

    run_id = str(uuid.uuid4())
    db.start_etl_run(run_id=run_id, mode=mode, tickers_requested=len(watchlist))
    logger.info(
        "Started ETL run %s | mode=%s | tickers=%d",
        run_id,
        mode,
        len(watchlist),
    )

    backfill_days = days_override if days_override is not None else config.extraction.backfill_days
    extra_checks: list[DataQualityCheck] = []
    raw_files: list[Path] = []
    tickers_succeeded = 0
    extraction_errors: list[str] = []

    try:
        # ---------------------------------------------------------------------
        # Stage 1: EXTRACT (API -> Raw Bronze JSON) or REPLAY from Bronze JSON
        # ---------------------------------------------------------------------
        if mode == "replay":
            allowed = {t.ticker for t in watchlist}
            raw_files = _discover_replay_files(config.raw_data_dir, ingest_date, allowed)
            tickers_succeeded = len(raw_files)
            if not raw_files:
                raise RuntimeError(
                    f"No Bronze JSON files found for replay in {config.raw_data_dir} "
                    f"(ingest_date={ingest_date or 'latest'})."
                )
            logger.info("Replaying %d raw JSON files from Bronze layer.", len(raw_files))
        else:
            latest_dates = db.get_latest_trade_dates() if mode == "incremental" else {}
            extract_results = extract_watchlist(
                watchlist=watchlist,
                raw_data_dir=config.raw_data_dir,
                mode=mode,
                backfill_days=backfill_days,
                overlap_days=config.extraction.incremental_overlap_days,
                latest_dates_by_ticker=latest_dates,
                request_delay_seconds=config.extraction.request_delay_seconds,
                ingest_date=ingest_date,
            )
            for res in extract_results:
                if res.success and res.raw_file_path is not None:
                    raw_files.append(res.raw_file_path)
                    tickers_succeeded += 1
                else:
                    msg = res.error or "Unknown extraction error"
                    extraction_errors.append(f"{res.ticker}: {msg}")
                    extra_checks.append(
                        DataQualityCheck(
                            ticker=res.ticker,
                            check_name="extraction_status",
                            status="FAIL",
                            affected_rows=0,
                            details=msg,
                        )
                    )

            if not raw_files:
                raise RuntimeError(
                    "All ticker extractions failed: " + "; ".join(extraction_errors)
                )

        # ---------------------------------------------------------------------
        # Stage 2: TRANSFORM (Bronze JSON -> Standardized DataFrame)
        # ---------------------------------------------------------------------
        raw_df = transform_raw_files(raw_files, project_root=config.project_root)

        # ---------------------------------------------------------------------
        # Stage 3: VALIDATE (Automated Data Quality Checks)
        # ---------------------------------------------------------------------
        report = validate_market_data(raw_df, config.data_quality)
        all_checks = extra_checks + report.checks

        # ---------------------------------------------------------------------
        # Stage 4: LOAD (Idempotent SQLite UPSERT + Audit Logs)
        # ---------------------------------------------------------------------
        rows_upserted, net_new_rows = db.upsert_ohlcv(report.clean_df)
        db.log_dq_checks(run_id, all_checks)

        dq_warnings = sum(1 for c in all_checks if c.status == "WARNING")
        dq_failures = sum(1 for c in all_checks if c.status == "FAIL")

        final_status = "PARTIAL_SUCCESS" if extraction_errors else "SUCCESS"
        error_summary = "; ".join(extraction_errors) if extraction_errors else None

        db.finish_etl_run(
            run_id=run_id,
            status=final_status,
            tickers_succeeded=tickers_succeeded,
            rows_extracted=report.rows_input,
            rows_valid=report.rows_valid,
            rows_quarantined=report.rows_quarantined,
            rows_upserted=rows_upserted,
            dq_warnings=dq_warnings,
            dq_failures=dq_failures,
            error_message=error_summary,
        )

        total_db_rows = db.get_total_ohlcv_rows()
        _print_run_summary(
            run_id=run_id,
            mode=mode,
            status=final_status,
            rows_extracted=report.rows_input,
            rows_valid=report.rows_valid,
            rows_quarantined=report.rows_quarantined,
            rows_upserted=rows_upserted,
            net_new_rows=net_new_rows,
            total_db_rows=total_db_rows,
            checks=all_checks,
            db=db,
            config=config,
        )
        return 0

    except Exception as exc:  # noqa: BLE001 — guarantee FAILED audit row before exit
        logger.exception("Pipeline failed fatally: %s", exc)
        db.log_dq_checks(run_id, extra_checks)
        db.finish_etl_run(
            run_id=run_id,
            status="FAILED",
            tickers_succeeded=tickers_succeeded,
            rows_extracted=0,
            rows_valid=0,
            rows_quarantined=0,
            rows_upserted=0,
            dq_warnings=sum(1 for c in extra_checks if c.status == "WARNING"),
            dq_failures=sum(1 for c in extra_checks if c.status == "FAIL") + 1,
            error_message=str(exc),
        )
        return 1


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Automated IHSG Market Data ETL & Volume Anomaly pipeline."
    )
    parser.add_argument(
        "--mode",
        choices=("backfill", "incremental", "replay"),
        default="incremental",
        help=(
            "'backfill' fetches full historical window; "
            "'incremental' fetches recent overlap since last stored trade_date "
            "(auto-backfilling any brand-new ticker); "
            "'replay' re-processes saved raw JSON files without calling the API."
        ),
    )
    parser.add_argument(
        "--days",
        type=int,
        default=None,
        help="Optional override for backfill lookback window in calendar days.",
    )
    parser.add_argument(
        "--tickers",
        type=str,
        default=None,
        help="Optional comma-separated ticker subset (e.g., BBCA.JK,BBRI.JK).",
    )
    parser.add_argument(
        "--ingest-date",
        type=str,
        default=None,
        help="Optional YYYY-MM-DD Bronze partition folder (especially for --mode replay).",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Optional custom path to settings.yaml.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )
    args = parser.parse_args()

    _configure_logging(verbose=args.verbose)
    exit_code = run_pipeline(
        mode=args.mode,
        days_override=args.days,
        tickers_arg=args.tickers,
        ingest_date=args.ingest_date,
        config_path=args.config,
    )
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
