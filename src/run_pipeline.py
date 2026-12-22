"""Single CLI entry point: `python -m src.run_pipeline --mode backfill|incremental|replay`."""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from pathlib import Path

import pandas as pd

from src.config import AppConfig, TickerConfig, load_config
from src.db import MarketDatabase
from src.extract import extract_watchlist
from src.transform import transform_raw_files
from src.validate import DataQualityCheck, ValidationReport, validate_market_data


def _select_watchlist(config: AppConfig, tickers_arg: str | None) -> list[TickerConfig]:
    if not tickers_arg:
        return list(config.watchlist)
    by_sym = {t.ticker: t for t in config.watchlist}
    return [
        by_sym.get(sym, TickerConfig(sym, sym, "Unclassified"))
        for raw in tickers_arg.split(",")
        if (sym := raw.strip().upper())
    ]


def _discover_replay_files(raw_dir: Path, ingest_date: str | None, allowed: set[str]) -> list[Path]:
    if not raw_dir.exists():
        return []
    if ingest_date:
        target = raw_dir / ingest_date
    else:
        dirs = sorted((p for p in raw_dir.iterdir() if p.is_dir()), reverse=True)
        if not dirs:
            return []
        target = dirs[0]
    if not target.exists():
        return []
    return [f for f in sorted(target.glob("*.json")) if not allowed or f.stem.upper() in allowed]


def _print_summary(
    run_id: str,
    mode: str,
    status: str,
    report: ValidationReport,
    checks: list[DataQualityCheck],
    rows_upserted: int,
    net_new: int,
    total_db_rows: int,
    db: MarketDatabase,
    config: AppConfig,
) -> None:
    print(f"\n{'=' * 78}\n  IHSG ETL SUMMARY | run_id={run_id} | mode={mode} | status={status}\n{'=' * 78}")
    print(
        f"  Extracted: {report.rows_input:,} | Valid: {report.rows_valid:,} "
        f"(Quarantined: {report.rows_quarantined:,})"
    )
    print(f"  Upserted : {rows_upserted:,} | Net New: {net_new:,} | Total in DB: {total_db_rows:,}")
    print("\n  Data Quality Checks:")
    for c in checks:
        print(f"    [{c.status:<7}] {c.ticker:<9} | {c.check_name:<32} | rows={c.affected_rows:<4} | {c.details}")

    if total_db_rows > 0:
        df = db.query_anomalies(config.anomaly_detection)
        flagged = df.loc[df["is_anomaly"] == 1]
        latest = df["trade_date"].max() if not df.empty else "N/A"
        latest_n = int((flagged["trade_date"] == latest).sum())
        print(f"\n  SQL Anomalies (Latest: {latest}): {len(flagged):,} total | {latest_n:,} on latest day")
        for r in flagged.head(5).itertuples(index=False):
            ret = f"{r.daily_return_pct:+.2f}%" if pd.notna(r.daily_return_pct) else "N/A"
            vr = f"{r.volume_ratio:.2f}x" if pd.notna(r.volume_ratio) else "N/A"
            vz = f"{r.vol_zscore:+.2f}" if pd.notna(r.vol_zscore) else "N/A"
            print(f"    - {r.trade_date} | {r.ticker:<8} | Rp {r.close:,.0f} ({ret}) | Vol {vr} (Z={vz}) -> {r.anomaly_signal}")
    print("=" * 78 + "\n")


def run_pipeline(
    mode: str = "incremental",
    days_override: int | None = None,
    tickers_arg: str | None = None,
    ingest_date: str | None = None,
    config_path: Path | None = None,
) -> int:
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
    db.start_etl_run(run_id, mode, len(watchlist))
    backfill_days = days_override if days_override is not None else config.extraction.backfill_days

    extra_checks: list[DataQualityCheck] = []
    raw_files: list[Path] = []
    errors: list[str] = []
    succeeded = 0

    try:
        if mode == "replay":
            raw_files = _discover_replay_files(config.raw_data_dir, ingest_date, {t.ticker for t in watchlist})
            succeeded = len(raw_files)
            if not raw_files:
                raise RuntimeError(f"No Bronze JSON files found for replay in {config.raw_data_dir}.")
        else:
            latest_dates = db.get_latest_trade_dates() if mode == "incremental" else {}
            results = extract_watchlist(
                watchlist, config.raw_data_dir, mode, backfill_days,
                config.extraction.incremental_overlap_days, latest_dates,
                config.extraction.request_delay_seconds, ingest_date,
            )
            for res in results:
                if res.success and res.raw_file_path:
                    raw_files.append(res.raw_file_path)
                    succeeded += 1
                else:
                    msg = res.error or "Unknown extraction error"
                    errors.append(f"{res.ticker}: {msg}")
                    extra_checks.append(DataQualityCheck(res.ticker, "extraction_status", "FAIL", 0, msg))
            if not raw_files:
                raise RuntimeError("All ticker extractions failed: " + "; ".join(errors))

        raw_df = transform_raw_files(raw_files, project_root=config.project_root)
        report = validate_market_data(raw_df, config.data_quality)
        all_checks = extra_checks + report.checks

        rows_upserted, net_new = db.upsert_ohlcv(report.clean_df)
        db.log_dq_checks(run_id, all_checks)

        status = "PARTIAL_SUCCESS" if errors else "SUCCESS"
        db.finish_etl_run(
            run_id, status, succeeded, report.rows_input, report.rows_valid,
            report.rows_quarantined, rows_upserted,
            sum(c.status == "WARNING" for c in all_checks),
            sum(c.status == "FAIL" for c in all_checks),
            "; ".join(errors) or None,
        )
        _print_summary(run_id, mode, status, report, all_checks, rows_upserted, net_new, db.get_total_ohlcv_rows(), db, config)
        return 0

    except Exception as exc:  # noqa: BLE001 — guarantee FAILED audit row before exit
        logger.exception("Pipeline failed: %s", exc)
        db.log_dq_checks(run_id, extra_checks)
        db.finish_etl_run(
            run_id, "FAILED", succeeded, 0, 0, 0, 0,
            sum(c.status == "WARNING" for c in extra_checks),
            sum(c.status == "FAIL" for c in extra_checks) + 1,
            str(exc),
        )
        return 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the IHSG Market Data ETL & Anomaly pipeline.")
    parser.add_argument("--mode", choices=("backfill", "incremental", "replay"), default="incremental")
    parser.add_argument("--days", type=int, default=None, help="Override backfill window (calendar days).")
    parser.add_argument("--tickers", type=str, default=None, help="Comma-separated ticker subset.")
    parser.add_argument("--ingest-date", type=str, default=None, help="YYYY-MM-DD Bronze partition folder.")
    parser.add_argument("--config", type=Path, default=None, help="Optional custom settings.yaml path.")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    sys.exit(run_pipeline(args.mode, args.days, args.tickers, args.ingest_date, args.config))


if __name__ == "__main__":
    main()
