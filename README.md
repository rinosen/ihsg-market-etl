# Automated IHSG Market Data ETL & Volume Anomaly Screener

A production-style Data Engineering & Analytics pipeline built for **Indonesian Stock Exchange (IDX / IHSG `.JK`)** equities. It ingests daily OHLCV market data into a raw JSON Bronze landing layer, enforces automated IDX-aware data quality checks in Python (`pandas`), loads time-series data via **idempotent SQL upserts** into SQLite (structured for drop-in PostgreSQL migration), detects abnormal volume spikes and price shocks using **SQL window functions**, and surfaces actionable signals plus pipeline health in an interactive **Streamlit** dashboard.

---

## Architecture Overview

```mermaid
flowchart LR
    A["Public Market API<br/>(yfinance / IDX .JK)"] --> B["Bronze Layer<br/>data/raw/YYYY-MM-DD/*.json"]
    B --> C["Transform & DQ Suite<br/>Python + pandas"]
    C --> D["Silver Layer (SQLite)<br/>fact_daily_ohlcv + audit tables"]
    D --> E["Analytical SQL Layer<br/>Window Functions & Z-Scores"]
    E --> F["Streamlit Dashboard<br/>Screener + Charts + DQ Health"]
```

### Key Engineering Highlights
- **Bronze / Silver / Gold Separation**: Raw upstream JSON payloads are persisted before transformation (`data/raw/YYYY-MM-DD/<TICKER>.json`), enabling full auditability and offline replay (`--mode replay`) without re-hitting external APIs.
- **Automated IDX-Aware Data Quality Suite**: Validates duplicates, nulls/non-positive prices, OHLC consistency, zero-volume days (suspensions/glitches), peer-calendar missing trading days (separating Indonesian public holidays like Lebaran from single-ticker gaps), and extreme single-day moves (contextualized around IDX ARA/ARB rules).
- **Idempotent Time-Series Storage**: Composite primary key `(ticker, trade_date)` with `ON CONFLICT ... DO UPDATE` guarantees re-running overlapping dates never creates duplicate rows. Full run telemetry is logged in `etl_runs` and `data_quality_logs`.
- **SQL-First Anomaly Detection**: Core analytics live in `sql/analytics/volume_price_anomalies.sql` using `LAG()` and rolling 20-trading-day window frames (`ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING`) to prevent baseline self-contamination, with Bessel-corrected rolling standard deviation and Z-scores.
- **PostgreSQL Migration Ready**: Database access is isolated inside `src/db.py` with a reference `sql/schema_postgres.sql` DDL using matching `ON CONFLICT` semantics.

---

## Tech Stack

| Layer | Technology | Role |
|---|---|---|
| Extract | Python, `yfinance`, JSON | Public IDX (`.JK`) OHLCV ingestion into partitioned Bronze JSON files |
| Transform & DQ | `pandas`, `PyYAML` | Schema normalization, quarantine vs warning validation rules |
| Storage | SQLite (WAL mode) + `schema_postgres.sql` | Time-series fact/dim tables, idempotent upserts, ETL & DQ audit logs |
| Analytics | SQL Window Functions (`LAG`, rolling frames) | 20-day rolling baselines, volume ratios, volume & return Z-scores |
| Visualization | Streamlit, Plotly | Interactive anomaly screener, dual-panel charts, pipeline health tab |
| Automation & Testing | GitHub Actions, Windows Task Scheduler, `pytest` | Post-IDX-close daily cron (17:30 WIB) and offline unit tests |

---

## Project Structure

```text
ihsg-market-etl/
├── .github/workflows/daily_etl.yml      # GitHub Actions post-close cron (10:30 UTC / 17:30 WIB)
├── config/settings.yaml                 # .JK watchlist, backfill window, DQ & anomaly thresholds
├── data/
│   ├── raw/                             # Bronze layer: raw JSON payloads partitioned by ingest date
│   └── processed/                       # Silver layer: SQLite database (ihsg_market.db)
├── sql/
│   ├── schema.sql                       # SQLite DDL (dim_tickers, fact_daily_ohlcv, etl_runs, data_quality_logs)
│   ├── schema_postgres.sql              # Equivalent PostgreSQL DDL for future migration
│   └── analytics/
│       ├── volume_price_anomalies.sql   # Rolling 20D baseline, LAG(), Z-scores, anomaly classification
│       └── latest_market_summary.sql    # Per-ticker date coverage & latest trading snapshot
├── src/
│   ├── config.py                        # Typed YAML config loader & WIB timezone helper
│   ├── extract.py                       # yfinance extractor -> strict RFC-8259 raw JSON
│   ├── transform.py                     # Raw JSON parser -> standardized pandas DataFrame
│   ├── validate.py                      # 6 automated DQ checks (quarantine vs warning)
│   ├── db.py                            # SQLite repository, custom SQRT(), idempotent upserts, CLI inspector
│   └── run_pipeline.py                  # Single CLI orchestrator (backfill / incremental / replay)
├── dashboard/app.py                     # Streamlit interactive screener, charts & pipeline health
├── scripts/register_windows_task.ps1    # Windows Task Scheduler registration template
├── tests/test_pipeline.py               # Offline pytest suite (transform, DQ, idempotency, SQL math)
├── LEARNING_GUIDE.md                    # Complete mentorship guide & hands-on walkthrough (Bahasa Indonesia)
└── requirements.txt
```

---

## Quickstart (Windows PowerShell)

```powershell
# 1. Create & activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# 2. Install dependencies
pip install -r requirements.txt

# 3. Run offline unit tests
pytest -v

# 4. Run initial 1-year historical backfill
python -m src.run_pipeline --mode backfill

# 5. Preview SQL anomaly output in terminal
python -m src.db --preview-anomalies --limit 15

# 6. Launch interactive Streamlit dashboard
streamlit run dashboard/app.py
```

For the full architectural deep-dive ("The Why") and step-by-step hands-on learning guide in **Bahasa Indonesia**, see [LEARNING_GUIDE.md](LEARNING_GUIDE.md).
