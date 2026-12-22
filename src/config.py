"""Configuration loader and typed settings models.

WHY a typed configuration module instead of reading raw YAML dicts everywhere:
  - Fails fast on typos or missing keys at startup rather than halfway through an ETL run.
  - Gives IDE autocomplete and clear documentation for every threshold and path.
  - Centralizes timezone handling for IDX (WIB = Asia/Jakarta, UTC+7) safely on Windows.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta, timezone, tzinfo
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

# Resolve repository root dynamically so the project works regardless of the
# current working directory (CLI, Streamlit, pytest, or Windows Task Scheduler).
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "settings.yaml"


def get_wib_timezone() -> tzinfo:
    """Return Asia/Jakarta (WIB, UTC+7) tzinfo with a safe Windows fallback.

    WHY: Windows does not ship with a system IANA timezone database. If the
    `tzdata` package is ever unavailable, `ZoneInfo("Asia/Jakarta")` raises
    `ZoneInfoNotFoundError`. Because WIB never observes Daylight Saving Time,
    a fixed UTC+7 offset is permanently accurate.
    """
    try:
        return ZoneInfo("Asia/Jakarta")
    except ZoneInfoNotFoundError:
        return timezone(timedelta(hours=7), name="WIB")


@dataclass(frozen=True)
class TickerConfig:
    ticker: str
    company_name: str
    sector: str


@dataclass(frozen=True)
class ExtractionConfig:
    backfill_days: int
    incremental_overlap_days: int
    request_delay_seconds: float


@dataclass(frozen=True)
class DataQualityConfig:
    extreme_daily_return_pct: float
    max_allowed_ticker_gap_days: int


@dataclass(frozen=True)
class AnomalyConfig:
    min_baseline_days: int
    volume_zscore_threshold: float
    volume_ratio_threshold: float
    price_zscore_threshold: float
    breakout_return_pct: float

    def to_sql_params(self) -> dict[str, float | int]:
        """Return parameter mapping matching `sql/analytics/volume_price_anomalies.sql`."""
        return {
            "min_baseline_days": int(self.min_baseline_days),
            "vol_zscore_threshold": float(self.volume_zscore_threshold),
            "vol_ratio_threshold": float(self.volume_ratio_threshold),
            "price_zscore_threshold": float(self.price_zscore_threshold),
            "breakout_return_pct": float(self.breakout_return_pct),
        }


@dataclass(frozen=True)
class AppConfig:
    project_name: str
    exchange: str
    currency: str
    timezone_name: str
    project_root: Path
    raw_data_dir: Path
    database_path: Path
    sql_dir: Path
    extraction: ExtractionConfig
    data_quality: DataQualityConfig
    anomaly_detection: AnomalyConfig
    watchlist: tuple[TickerConfig, ...]


def _resolve_path(path_str: str, base_dir: Path) -> Path:
    path = Path(path_str)
    return path if path.is_absolute() else (base_dir / path).resolve()


def load_config(config_path: Optional[Path] = None) -> AppConfig:
    """Load and validate YAML settings, applying optional environment overrides."""
    resolved_config_path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH
    if not resolved_config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {resolved_config_path}")

    with resolved_config_path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    project_cfg = raw["project"]
    paths_cfg = raw["paths"]
    extract_cfg = raw["extraction"]
    dq_cfg = raw["data_quality"]
    anomaly_cfg = raw["anomaly_detection"]

    # Allow overriding the SQLite path via environment variable (useful for CI/tests).
    db_path_str = os.getenv("IHSG_DB_PATH") or paths_cfg["database_path"]

    watchlist = tuple(
        TickerConfig(
            ticker=item["ticker"].strip().upper(),
            company_name=item["company_name"].strip(),
            sector=item["sector"].strip(),
        )
        for item in raw.get("watchlist", [])
    )

    if not watchlist:
        raise ValueError("Watchlist in config/settings.yaml cannot be empty.")

    return AppConfig(
        project_name=project_cfg["name"],
        exchange=project_cfg["exchange"],
        currency=project_cfg["currency"],
        timezone_name=project_cfg["timezone"],
        project_root=PROJECT_ROOT,
        raw_data_dir=_resolve_path(paths_cfg["raw_data_dir"], PROJECT_ROOT),
        database_path=_resolve_path(db_path_str, PROJECT_ROOT),
        sql_dir=_resolve_path(paths_cfg["sql_dir"], PROJECT_ROOT),
        extraction=ExtractionConfig(
            backfill_days=int(extract_cfg["backfill_days"]),
            incremental_overlap_days=int(extract_cfg["incremental_overlap_days"]),
            request_delay_seconds=float(extract_cfg["request_delay_seconds"]),
        ),
        data_quality=DataQualityConfig(
            extreme_daily_return_pct=float(dq_cfg["extreme_daily_return_pct"]),
            max_allowed_ticker_gap_days=int(dq_cfg["max_allowed_ticker_gap_days"]),
        ),
        anomaly_detection=AnomalyConfig(
            min_baseline_days=int(anomaly_cfg["min_baseline_days"]),
            volume_zscore_threshold=float(anomaly_cfg["volume_zscore_threshold"]),
            volume_ratio_threshold=float(anomaly_cfg["volume_ratio_threshold"]),
            price_zscore_threshold=float(anomaly_cfg["price_zscore_threshold"]),
            breakout_return_pct=float(anomaly_cfg["breakout_return_pct"]),
        ),
        watchlist=watchlist,
    )
