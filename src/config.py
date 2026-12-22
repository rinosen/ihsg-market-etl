"""Typed YAML configuration loader and WIB timezone helper."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta, timezone, tzinfo
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "settings.yaml"


def get_wib_timezone() -> tzinfo:
    """Return WIB (UTC+7); falls back to fixed offset when Windows lacks tzdata."""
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
        return {
            "min_baseline_days": int(self.min_baseline_days),
            "vol_zscore_threshold": float(self.volume_zscore_threshold),
            "vol_ratio_threshold": float(self.volume_ratio_threshold),
            "price_zscore_threshold": float(self.price_zscore_threshold),
            "breakout_return_pct": float(self.breakout_return_pct),
        }


@dataclass(frozen=True)
class AppConfig:
    project_root: Path
    raw_data_dir: Path
    database_path: Path
    sql_dir: Path
    extraction: ExtractionConfig
    data_quality: DataQualityConfig
    anomaly_detection: AnomalyConfig
    watchlist: tuple[TickerConfig, ...]


def _resolve(path_str: str) -> Path:
    p = Path(path_str)
    return p if p.is_absolute() else (PROJECT_ROOT / p).resolve()


def load_config(config_path: Path | None = None) -> AppConfig:
    path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))

    watchlist = tuple(
        TickerConfig(
            ticker=item["ticker"].strip().upper(),
            company_name=item["company_name"].strip(),
            sector=item["sector"].strip(),
        )
        for item in raw.get("watchlist", [])
    )
    if not watchlist:
        raise ValueError("Watchlist in settings.yaml cannot be empty.")

    paths = raw["paths"]
    ext, dq, anom = raw["extraction"], raw["data_quality"], raw["anomaly_detection"]
    return AppConfig(
        project_root=PROJECT_ROOT,
        raw_data_dir=_resolve(paths["raw_data_dir"]),
        database_path=_resolve(os.getenv("IHSG_DB_PATH") or paths["database_path"]),
        sql_dir=_resolve(paths["sql_dir"]),
        extraction=ExtractionConfig(
            int(ext["backfill_days"]),
            int(ext["incremental_overlap_days"]),
            float(ext["request_delay_seconds"]),
        ),
        data_quality=DataQualityConfig(
            float(dq["extreme_daily_return_pct"]),
            int(dq["max_allowed_ticker_gap_days"]),
        ),
        anomaly_detection=AnomalyConfig(
            int(anom["min_baseline_days"]),
            float(anom["volume_zscore_threshold"]),
            float(anom["volume_ratio_threshold"]),
            float(anom["price_zscore_threshold"]),
            float(anom["breakout_return_pct"]),
        ),
        watchlist=watchlist,
    )
