"""Transform layer: parse Bronze JSON payloads into one standardized DataFrame."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Sequence

import pandas as pd

logger = logging.getLogger(__name__)

STANDARD_COLUMNS: list[str] = [
    "ticker", "trade_date", "open", "high", "low", "close",
    "adj_close", "volume", "dividends", "stock_splits", "source", "raw_file_path",
]
NUMERIC_COLUMNS: list[str] = [
    "open", "high", "low", "close", "adj_close", "volume", "dividends", "stock_splits",
]


def _lineage_path(file_path: Path, project_root: Path | None) -> str:
    if project_root is not None:
        try:
            return file_path.resolve().relative_to(project_root.resolve()).as_posix()
        except ValueError:
            pass
    return file_path.as_posix()


def load_raw_json_file(file_path: Path, project_root: Path | None = None) -> pd.DataFrame:
    payload = json.loads(file_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or "metadata" not in payload or "records" not in payload:
        raise ValueError(f"Malformed Bronze JSON in {file_path}")

    records = payload["records"]
    if not records:
        return pd.DataFrame(columns=STANDARD_COLUMNS)

    meta = payload["metadata"]
    df = pd.DataFrame(records).reindex(columns=STANDARD_COLUMNS)
    df["ticker"] = str(meta["ticker"]).strip().upper()
    df["source"] = str(meta.get("source", "yfinance")).strip()
    df["raw_file_path"] = _lineage_path(file_path, project_root)
    df["trade_date"] = pd.to_datetime(df["trade_date"], errors="coerce").dt.strftime("%Y-%m-%d")

    # Coerce malformed numeric values to NaN so validate.py catches and logs them explicitly.
    df[NUMERIC_COLUMNS] = df[NUMERIC_COLUMNS].apply(pd.to_numeric, errors="coerce")
    df[["dividends", "stock_splits"]] = df[["dividends", "stock_splits"]].fillna(0.0)
    df["adj_close"] = df["adj_close"].fillna(df["close"])
    return df


def transform_raw_files(
    file_paths: Sequence[Path],
    project_root: Path | None = None,
) -> pd.DataFrame:
    frames = [
        frame
        for p in file_paths
        if p.exists() and not (frame := load_raw_json_file(p, project_root)).empty
    ]
    if not frames:
        return pd.DataFrame(columns=STANDARD_COLUMNS)

    combined = (
        pd.concat(frames, ignore_index=True)
        .sort_values(["ticker", "trade_date"], na_position="last", kind="mergesort")
        .reset_index(drop=True)
    )
    logger.info("Transformed %d JSON files -> %d rows (%d tickers).", len(frames), len(combined), combined["ticker"].nunique())
    return combined
