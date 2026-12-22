"""SQLite database repository (isolated here so PostgreSQL migration touches only this file)."""

from __future__ import annotations

import argparse
import logging
import math
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Sequence

import pandas as pd

from src.config import AnomalyConfig, TickerConfig, load_config
from src.validate import DataQualityCheck

logger = logging.getLogger(__name__)

_OHLCV_UPSERT_SQL = """
INSERT INTO fact_daily_ohlcv (
    ticker, trade_date, open, high, low, close, adj_close,
    volume, dividends, stock_splits, source, raw_file_path, ingested_at
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (ticker, trade_date) DO UPDATE SET
    open          = excluded.open,
    high          = excluded.high,
    low           = excluded.low,
    close         = excluded.close,
    adj_close     = excluded.adj_close,
    volume        = excluded.volume,
    dividends     = excluded.dividends,
    stock_splits  = excluded.stock_splits,
    source        = excluded.source,
    raw_file_path = excluded.raw_file_path,
    ingested_at   = excluded.ingested_at;
"""

_OHLCV_COLS = [
    "ticker", "trade_date", "open", "high", "low", "close",
    "adj_close", "volume", "dividends", "stock_splits", "source", "raw_file_path",
]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _safe_sqrt(value: float | None) -> float | None:
    """Custom SQLite SQRT() immune to missing math extensions and -1e-12 variance float drift."""
    if value is None:
        return None
    return 0.0 if value <= 0.0 else math.sqrt(value)


class MarketDatabase:
    def __init__(self, db_path: Path, sql_dir: Path) -> None:
        self.db_path = Path(db_path)
        self.sql_dir = Path(sql_dir)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys = ON;")  # Disabled by default in SQLite.
            conn.execute("PRAGMA journal_mode = WAL;")  # Allows concurrent Streamlit reads during ETL writes.
            conn.create_function("SQRT", 1, _safe_sqrt)
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _read_sql(self, relative_path: str) -> str:
        return (self.sql_dir / relative_path).read_text(encoding="utf-8")

    def initialize_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(self._read_sql("schema.sql"))

    def upsert_tickers(self, tickers: Sequence[TickerConfig]) -> int:
        if not tickers:
            return 0
        now = _utc_now()
        sql = """
            INSERT INTO dim_tickers (ticker, company_name, sector, exchange, currency, is_active, updated_at)
            VALUES (?, ?, ?, 'IDX', 'IDR', 1, ?)
            ON CONFLICT (ticker) DO UPDATE SET
                company_name = excluded.company_name,
                sector       = excluded.sector,
                is_active    = 1,
                updated_at   = excluded.updated_at;
        """
        with self.connect() as conn:
            conn.executemany(sql, [(t.ticker, t.company_name, t.sector, now) for t in tickers])
        return len(tickers)

    def get_latest_trade_dates(self) -> dict[str, str]:
        if not self.db_path.exists():
            return {}
        with self.connect() as conn:
            rows = conn.execute("SELECT ticker, MAX(trade_date) AS dt FROM fact_daily_ohlcv GROUP BY ticker;").fetchall()
            return {r["ticker"]: r["dt"] for r in rows}

    def get_total_ohlcv_rows(self) -> int:
        with self.connect() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM fact_daily_ohlcv;").fetchone()[0])

    def upsert_ohlcv(self, df: pd.DataFrame) -> tuple[int, int]:
        """Idempotently upsert OHLCV rows; returns `(rows_processed, net_new_rows)`."""
        if df.empty:
            return 0, 0
        now = _utc_now()
        records = [
            (
                str(t), str(d), float(o), float(h), float(l), float(c), float(ac),
                int(v), float(div), float(spl), str(src),
                str(raw) if pd.notna(raw) else None, now,
            )
            for t, d, o, h, l, c, ac, v, div, spl, src, raw in df[_OHLCV_COLS].itertuples(index=False, name=None)
        ]
        with self.connect() as conn:
            before = int(conn.execute("SELECT COUNT(*) FROM fact_daily_ohlcv;").fetchone()[0])
            conn.executemany(_OHLCV_UPSERT_SQL, records)
            after = int(conn.execute("SELECT COUNT(*) FROM fact_daily_ohlcv;").fetchone()[0])
        net_new = after - before
        logger.info("Upserted %d OHLCV rows (net new: %d | total: %d).", len(records), net_new, after)
        return len(records), net_new

    def start_etl_run(self, run_id: str, mode: str, tickers_requested: int) -> None:
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO etl_runs (run_id, started_at, mode, status, tickers_requested) VALUES (?, ?, ?, 'RUNNING', ?);",
                (run_id, _utc_now(), mode, tickers_requested),
            )

    def finish_etl_run(
        self,
        run_id: str,
        status: str,
        tickers_succeeded: int,
        rows_extracted: int,
        rows_valid: int,
        rows_quarantined: int,
        rows_upserted: int,
        dq_warnings: int,
        dq_failures: int,
        error_message: str | None = None,
    ) -> None:
        sql = """
            UPDATE etl_runs
            SET finished_at = ?, status = ?, tickers_succeeded = ?, rows_extracted = ?,
                rows_valid = ?, rows_quarantined = ?, rows_upserted = ?,
                dq_warnings = ?, dq_failures = ?, error_message = ?
            WHERE run_id = ?;
        """
        with self.connect() as conn:
            conn.execute(
                sql,
                (
                    _utc_now(), status, tickers_succeeded, rows_extracted,
                    rows_valid, rows_quarantined, rows_upserted,
                    dq_warnings, dq_failures, error_message, run_id,
                ),
            )

    def log_dq_checks(self, run_id: str, checks: Sequence[DataQualityCheck]) -> None:
        if not checks:
            return
        now = _utc_now()
        sql = """
            INSERT INTO data_quality_logs (run_id, checked_at, ticker, check_name, status, affected_rows, details)
            VALUES (?, ?, ?, ?, ?, ?, ?);
        """
        rows = [(run_id, now, c.ticker, c.check_name, c.status, int(c.affected_rows), c.details) for c in checks]
        with self.connect() as conn:
            conn.executemany(sql, rows)

    def query_anomalies(
        self,
        anomaly_config: AnomalyConfig,
        param_overrides: dict[str, float | int] | None = None,
    ) -> pd.DataFrame:
        params = anomaly_config.to_sql_params() | (param_overrides or {})
        with self.connect() as conn:
            return pd.read_sql_query(self._read_sql("analytics/volume_price_anomalies.sql"), conn, params=params)

    def query_market_summary(self) -> pd.DataFrame:
        with self.connect() as conn:
            return pd.read_sql_query(self._read_sql("analytics/latest_market_summary.sql"), conn)

    def get_recent_runs(self, limit: int = 25) -> pd.DataFrame:
        with self.connect() as conn:
            return pd.read_sql_query(
                "SELECT * FROM etl_runs ORDER BY started_at DESC LIMIT ?;",
                conn,
                params=(int(limit),),
            )

    def get_dq_logs(self, run_id: str | None = None, limit: int = 200) -> pd.DataFrame:
        sql = """
            SELECT log_id, run_id, checked_at, ticker, check_name, status, affected_rows, details
            FROM data_quality_logs
            WHERE (:run_id IS NULL OR run_id = :run_id)
            ORDER BY
                CASE WHEN :run_id IS NOT NULL THEN
                    CASE status WHEN 'FAIL' THEN 1 WHEN 'WARNING' THEN 2 WHEN 'INFO' THEN 3 ELSE 4 END
                END ASC,
                log_id DESC
            LIMIT :limit;
        """
        with self.connect() as conn:
            return pd.read_sql_query(sql, conn, params={"run_id": run_id, "limit": int(limit)})


def _cli_inspect() -> None:
    parser = argparse.ArgumentParser(description="Inspect SQLite coverage and preview analytical SQL anomalies.")
    parser.add_argument("--preview-anomalies", action="store_true")
    parser.add_argument("--all-rows", action="store_true")
    parser.add_argument("--summary", action="store_true")
    parser.add_argument("--limit", type=int, default=15)
    args = parser.parse_args()

    cfg = load_config()
    if not cfg.database_path.exists():
        print(f"Database not found at {cfg.database_path}. Run the ETL pipeline first.")
        return

    db = MarketDatabase(cfg.database_path, cfg.sql_dir)
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 160)

    if args.summary or not args.preview_anomalies:
        print("\n=== Per-Ticker Coverage Summary ===")
        print(db.query_market_summary().to_string(index=False))
        print(f"\nTotal rows in fact_daily_ohlcv: {db.get_total_ohlcv_rows():,}")

    if args.preview_anomalies:
        print("\n=== Volume & Price Anomalies ===")
        df = db.query_anomalies(cfg.anomaly_detection)
        if not args.all_rows:
            df = df.loc[df["is_anomaly"] == 1]
        cols = [
            "trade_date", "ticker", "close", "daily_return_pct",
            "volume", "volume_ratio", "vol_zscore", "return_zscore", "anomaly_signal",
        ]
        print("No anomalies detected." if df.empty else df[cols].head(args.limit).to_string(index=False))


if __name__ == "__main__":
    _cli_inspect()
