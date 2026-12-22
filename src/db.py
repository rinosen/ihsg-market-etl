"""Database abstraction layer (SQLite default, structured for PostgreSQL migration).

WHY isolate all SQL execution in one module (`src/db.py`):
  - The rest of the codebase (extract, transform, validate, dashboard) never
    touches `sqlite3` directly. Migrating later to PostgreSQL (`psycopg` or
    `SQLAlchemy`) only requires replacing the connection & parameter style here,
    because our schema (`sql/schema_postgres.sql`) and `ON CONFLICT` upserts
    are already PostgreSQL-compatible.
  - Registers a safe `SQRT()` function on every SQLite connection so analytical
    Z-score SQL runs reliably across all Python/SQLite builds on Windows.
"""

from __future__ import annotations

import argparse
import logging
import math
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional, Sequence

import pandas as pd

from src.config import AnomalyConfig, TickerConfig, load_config
from src.validate import DataQualityCheck

logger = logging.getLogger(__name__)


def _safe_sqrt(value: Optional[float]) -> Optional[float]:
    """SQLite user-defined `SQRT()` function resistant to NULL and float drift.

    WHY: Not all SQLite binaries ship with `SQLITE_ENABLE_MATH_FUNCTIONS`, and
    computing `E[X^2] - E[X]^2` in floating point can produce `-1e-12` for
    constant series. Returning `0.0` for non-positive tiny residuals prevents
    `ValueError: math domain error` in analytical queries.
    """
    if value is None:
        return None
    if value <= 0.0:
        return 0.0
    return math.sqrt(value)


class MarketDatabase:
    """SQLite database repository for IDX market data, audit logs, and analytics."""

    def __init__(self, db_path: Path, sql_dir: Path) -> None:
        self.db_path = Path(db_path)
        self.sql_dir = Path(sql_dir)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        """Open a configured SQLite connection with FK constraints, WAL, and SQRT."""
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            # Enforce referential integrity (disabled by default in SQLite!).
            conn.execute("PRAGMA foreign_keys = ON;")
            # WAL (Write-Ahead Logging) allows Streamlit reads while ETL writes.
            conn.execute("PRAGMA journal_mode = WAL;")
            # Guarantee `SQRT()` works on every Windows/Python SQLite build.
            conn.create_function("SQRT", 1, _safe_sqrt)
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _read_sql_file(self, relative_path: str) -> str:
        sql_path = self.sql_dir / relative_path
        if not sql_path.exists():
            raise FileNotFoundError(f"SQL file not found: {sql_path}")
        return sql_path.read_text(encoding="utf-8")

    def initialize_schema(self) -> None:
        """Create tables and indexes idempotently from `sql/schema.sql`."""
        ddl_sql = self._read_sql_file("schema.sql")
        with self.connect() as conn:
            conn.executescript(ddl_sql)
        logger.info("Initialized SQLite schema at %s", self.db_path)

    def upsert_tickers(self, tickers: Sequence[TickerConfig]) -> int:
        """Idempotently upsert tracked `.JK` stocks into `dim_tickers`."""
        if not tickers:
            return 0

        now_iso = datetime.now(timezone.utc).isoformat()
        sql = """
            INSERT INTO dim_tickers (
                ticker, company_name, sector, exchange, currency, is_active, updated_at
            )
            VALUES (?, ?, ?, 'IDX', 'IDR', 1, ?)
            ON CONFLICT (ticker) DO UPDATE SET
                company_name = excluded.company_name,
                sector       = excluded.sector,
                is_active    = 1,
                updated_at   = excluded.updated_at;
        """
        rows = [(t.ticker, t.company_name, t.sector, now_iso) for t in tickers]
        with self.connect() as conn:
            conn.executemany(sql, rows)
        return len(rows)

    def get_latest_trade_dates(self) -> dict[str, str]:
        """Return `{ticker: max_trade_date}` to power incremental extraction."""
        if not self.db_path.exists():
            return {}
        sql = """
            SELECT ticker, MAX(trade_date) AS latest_trade_date
            FROM fact_daily_ohlcv
            GROUP BY ticker;
        """
        with self.connect() as conn:
            cursor = conn.execute(sql)
            return {row["ticker"]: row["latest_trade_date"] for row in cursor.fetchall()}

    def get_total_ohlcv_rows(self) -> int:
        """Return total row count in `fact_daily_ohlcv`."""
        with self.connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM fact_daily_ohlcv;").fetchone()
            return int(row["cnt"]) if row else 0

    def upsert_ohlcv(self, df: pd.DataFrame) -> tuple[int, int]:
        """Idempotently upsert cleaned daily OHLCV rows into `fact_daily_ohlcv`.

        Returns:
            `(rows_processed, net_new_rows)` so operators can immediately verify
            idempotency when re-running overlapping dates (`net_new_rows == 0`).
        """
        if df.empty:
            return 0, 0

        now_iso = datetime.now(timezone.utc).isoformat()
        sql = """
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

        records = [
            (
                str(r.ticker),
                str(r.trade_date),
                float(r.open),
                float(r.high),
                float(r.low),
                float(r.close),
                float(r.adj_close),
                int(r.volume),
                float(r.dividends),
                float(r.stock_splits),
                str(r.source),
                str(r.raw_file_path) if pd.notna(r.raw_file_path) else None,
                now_iso,
            )
            for r in df.itertuples(index=False)
        ]

        with self.connect() as conn:
            before_count = int(
                conn.execute("SELECT COUNT(*) FROM fact_daily_ohlcv;").fetchone()[0]
            )
            conn.executemany(sql, records)
            after_count = int(
                conn.execute("SELECT COUNT(*) FROM fact_daily_ohlcv;").fetchone()[0]
            )

        net_new_rows = after_count - before_count
        logger.info(
            "Upserted %d OHLCV rows (net new: %d | total in DB: %d).",
            len(records),
            net_new_rows,
            after_count,
        )
        return len(records), net_new_rows

    def start_etl_run(self, run_id: str, mode: str, tickers_requested: int) -> None:
        """Insert an initial `RUNNING` audit row into `etl_runs`."""
        now_iso = datetime.now(timezone.utc).isoformat()
        sql = """
            INSERT INTO etl_runs (run_id, started_at, mode, status, tickers_requested)
            VALUES (?, ?, ?, 'RUNNING', ?);
        """
        with self.connect() as conn:
            conn.execute(sql, (run_id, now_iso, mode, tickers_requested))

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
        error_message: Optional[str] = None,
    ) -> None:
        """Finalize an `etl_runs` record with execution metrics and outcome."""
        now_iso = datetime.now(timezone.utc).isoformat()
        sql = """
            UPDATE etl_runs
            SET
                finished_at       = ?,
                status            = ?,
                tickers_succeeded = ?,
                rows_extracted    = ?,
                rows_valid        = ?,
                rows_quarantined  = ?,
                rows_upserted     = ?,
                dq_warnings       = ?,
                dq_failures       = ?,
                error_message     = ?
            WHERE run_id = ?;
        """
        with self.connect() as conn:
            conn.execute(
                sql,
                (
                    now_iso,
                    status,
                    tickers_succeeded,
                    rows_extracted,
                    rows_valid,
                    rows_quarantined,
                    rows_upserted,
                    dq_warnings,
                    dq_failures,
                    error_message,
                    run_id,
                ),
            )

    def log_dq_checks(self, run_id: str, checks: Sequence[DataQualityCheck]) -> None:
        """Persist every automated DQ check result into `data_quality_logs`."""
        if not checks:
            return
        now_iso = datetime.now(timezone.utc).isoformat()
        sql = """
            INSERT INTO data_quality_logs (
                run_id, checked_at, ticker, check_name, status, affected_rows, details
            )
            VALUES (?, ?, ?, ?, ?, ?, ?);
        """
        rows = [
            (
                run_id,
                now_iso,
                c.ticker,
                c.check_name,
                c.status,
                int(c.affected_rows),
                c.details,
            )
            for c in checks
        ]
        with self.connect() as conn:
            conn.executemany(sql, rows)

    def query_anomalies(
        self,
        anomaly_config: AnomalyConfig,
        param_overrides: Optional[dict[str, float | int]] = None,
    ) -> pd.DataFrame:
        """Execute `sql/analytics/volume_price_anomalies.sql` and return a DataFrame."""
        sql = self._read_sql_file("analytics/volume_price_anomalies.sql")
        params = anomaly_config.to_sql_params()
        if param_overrides:
            params.update(param_overrides)
        with self.connect() as conn:
            return pd.read_sql_query(sql, conn, params=params)

    def query_market_summary(self) -> pd.DataFrame:
        """Execute `sql/analytics/latest_market_summary.sql` and return a DataFrame."""
        sql = self._read_sql_file("analytics/latest_market_summary.sql")
        with self.connect() as conn:
            return pd.read_sql_query(sql, conn)

    def get_recent_runs(self, limit: int = 25) -> pd.DataFrame:
        """Fetch recent pipeline runs from `etl_runs`."""
        sql = """
            SELECT
                run_id,
                started_at,
                finished_at,
                mode,
                status,
                tickers_requested,
                tickers_succeeded,
                rows_extracted,
                rows_valid,
                rows_quarantined,
                rows_upserted,
                dq_warnings,
                dq_failures,
                error_message
            FROM etl_runs
            ORDER BY started_at DESC
            LIMIT ?;
        """
        with self.connect() as conn:
            return pd.read_sql_query(sql, conn, params=(int(limit),))

    def get_dq_logs(
        self,
        run_id: Optional[str] = None,
        limit: int = 200,
    ) -> pd.DataFrame:
        """Fetch automated data quality logs, optionally filtered to one run."""
        if run_id:
            sql = """
                SELECT log_id, run_id, checked_at, ticker, check_name, status, affected_rows, details
                FROM data_quality_logs
                WHERE run_id = ?
                ORDER BY
                    CASE status WHEN 'FAIL' THEN 1 WHEN 'WARNING' THEN 2 WHEN 'INFO' THEN 3 ELSE 4 END,
                    log_id ASC
                LIMIT ?;
            """
            params: tuple = (run_id, int(limit))
        else:
            sql = """
                SELECT log_id, run_id, checked_at, ticker, check_name, status, affected_rows, details
                FROM data_quality_logs
                ORDER BY log_id DESC
                LIMIT ?;
            """
            params = (int(limit),)

        with self.connect() as conn:
            return pd.read_sql_query(sql, conn, params=params)


def _cli_inspect() -> None:
    """Lightweight CLI helper so Windows users can inspect SQLite without sqlite3.exe.

    Example:
        python -m src.db --preview-anomalies --limit 15
        python -m src.db --summary
    """
    parser = argparse.ArgumentParser(
        description="Inspect the IHSG SQLite database and preview analytical SQL output."
    )
    parser.add_argument(
        "--preview-anomalies",
        action="store_true",
        help="Run sql/analytics/volume_price_anomalies.sql and print detected anomalies.",
    )
    parser.add_argument(
        "--all-rows",
        action="store_true",
        help="Include NORMAL rows when previewing anomalies.",
    )
    parser.add_argument(
        "--summary",
        action="store_true",
        help="Print per-ticker coverage summary from sql/analytics/latest_market_summary.sql.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=15,
        help="Maximum rows to display (default: 15).",
    )
    args = parser.parse_args()

    cfg = load_config()
    if not cfg.database_path.exists():
        print(f"Database not found at {cfg.database_path}. Run the ETL pipeline first.")
        return

    db = MarketDatabase(cfg.database_path, cfg.sql_dir)
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 160)

    if args.summary or not args.preview_anomalies:
        print("\n=== Per-Ticker Coverage Summary (sql/analytics/latest_market_summary.sql) ===")
        summary_df = db.query_market_summary()
        print(summary_df.to_string(index=False))
        print(f"\nTotal rows in fact_daily_ohlcv: {db.get_total_ohlcv_rows():,}")

    if args.preview_anomalies:
        print("\n=== Volume & Price Anomalies (sql/analytics/volume_price_anomalies.sql) ===")
        anomalies_df = db.query_anomalies(cfg.anomaly_detection)
        if not args.all_rows:
            anomalies_df = anomalies_df.loc[anomalies_df["is_anomaly"] == 1]

        cols = [
            "trade_date",
            "ticker",
            "close",
            "daily_return_pct",
            "volume",
            "volume_ratio",
            "vol_zscore",
            "return_zscore",
            "anomaly_signal",
        ]
        if anomalies_df.empty:
            print("No anomalies detected under current thresholds.")
        else:
            print(anomalies_df[cols].head(args.limit).to_string(index=False))


if __name__ == "__main__":
    _cli_inspect()
