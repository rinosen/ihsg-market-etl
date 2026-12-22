"""Transform layer: parse raw Bronze JSON files into a standardized tabular DataFrame.

WHY Transform is separated from Validate:
  - Transform focuses purely on structural normalization: reading JSON payloads,
    enforcing canonical column names, standardizing ISO dates, coercing numeric
    types, and attaching data lineage (`raw_file_path`, `source`).
  - Validate (`src/validate.py`) then audits data quality rules on the unified
    DataFrame without mixing file I/O concerns into business rules.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Optional, Sequence

import pandas as pd

logger = logging.getLogger(__name__)

STANDARD_COLUMNS: list[str] = [
    "ticker",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "adj_close",
    "volume",
    "dividends",
    "stock_splits",
    "source",
    "raw_file_path",
]

NUMERIC_FLOAT_COLUMNS: tuple[str, ...] = (
    "open",
    "high",
    "low",
    "close",
    "adj_close",
    "dividends",
    "stock_splits",
)


def _format_lineage_path(file_path: Path, project_root: Optional[Path]) -> str:
    """Store relative POSIX paths (e.g., `data/raw/2026-12-22/BBCA.JK.json`).

    WHY: Relative forward-slash paths keep lineage readable and portable across
    Windows and Linux environments (such as local dev vs GitHub Actions).
    """
    if project_root is not None:
        try:
            return file_path.resolve().relative_to(project_root.resolve()).as_posix()
        except ValueError:
            pass
    return file_path.as_posix()


def load_raw_json_file(
    file_path: Path,
    project_root: Optional[Path] = None,
) -> pd.DataFrame:
    """Parse a single Bronze JSON file into a standardized pandas DataFrame."""
    with file_path.open("r", encoding="utf-8") as fh:
        payload = json.load(fh)

    if not isinstance(payload, dict) or "metadata" not in payload or "records" not in payload:
        raise ValueError(f"Malformed Bronze JSON structure in {file_path}")

    metadata = payload["metadata"]
    records = payload["records"]
    if not records:
        return pd.DataFrame(columns=STANDARD_COLUMNS)

    df = pd.DataFrame(records)

    # Attach metadata and lineage columns from the JSON envelope.
    df["ticker"] = str(metadata["ticker"]).strip().upper()
    df["source"] = str(metadata.get("source", "yfinance")).strip()
    df["raw_file_path"] = _format_lineage_path(file_path, project_root)

    # Guarantee all expected columns exist even if an upstream payload omits optional fields.
    for col in STANDARD_COLUMNS:
        if col not in df.columns:
            df[col] = None

    # Normalize trade_date strictly to ISO 'YYYY-MM-DD' strings; invalid dates
    # become NaT -> None so `validate.py` can catch and quarantine them explicitly.
    parsed_dates = pd.to_datetime(df["trade_date"], errors="coerce")
    df["trade_date"] = parsed_dates.dt.strftime("%Y-%m-%d")

    # Coerce all price/action columns to float; malformed values become NaN for DQ checks.
    for col in NUMERIC_FLOAT_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Volume stays numeric (float during validation to preserve NaN detection before int cast).
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce")

    # Default missing corporate action fields to 0.0 (most trading days have no dividend/split).
    df["dividends"] = df["dividends"].fillna(0.0)
    df["stock_splits"] = df["stock_splits"].fillna(0.0)

    # Fallback: if upstream omitted `adj_close` on a valid row, default to `close`.
    df["adj_close"] = df["adj_close"].fillna(df["close"])

    return df[STANDARD_COLUMNS]


def transform_raw_files(
    file_paths: Sequence[Path],
    project_root: Optional[Path] = None,
) -> pd.DataFrame:
    """Parse and combine multiple Bronze JSON files into one sorted DataFrame."""
    frames: list[pd.DataFrame] = []
    for path in file_paths:
        if not path.exists():
            logger.warning("Skipping missing raw file: %s", path)
            continue
        frame = load_raw_json_file(path, project_root=project_root)
        if not frame.empty:
            frames.append(frame)

    if not frames:
        return pd.DataFrame(columns=STANDARD_COLUMNS)

    combined = pd.concat(frames, ignore_index=True)

    # Sort deterministically so downstream deduplication and return calculations
    # produce reproducible results across runs.
    combined = combined.sort_values(
        by=["ticker", "trade_date"],
        ascending=[True, True],
        na_position="last",
        kind="mergesort",
    ).reset_index(drop=True)

    logger.info(
        "Transformed %d raw JSON files into %d tabular rows across %d tickers.",
        len(frames),
        len(combined),
        combined["ticker"].nunique(),
    )
    return combined
