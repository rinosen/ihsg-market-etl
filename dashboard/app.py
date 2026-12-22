"""Streamlit dashboard querying SQLite and analytical SQL directly: `streamlit run dashboard/app.py`."""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

# Ensure `src.*` imports work regardless of the working directory used by `streamlit run`.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import AnomalyConfig, load_config  # noqa: E402
from src.db import MarketDatabase  # noqa: E402

SIGNAL_STYLES = {
    "UNUSUAL_VOLUME_BREAKOUT": {"color": "#10B981", "symbol": "triangle-up", "label": "Volume Breakout"},
    "HIGH_VOLUME_SELLOFF": {"color": "#EF4444", "symbol": "triangle-down", "label": "High-Vol Selloff"},
    "VOLUME_SPIKE_NEUTRAL": {"color": "#F59E0B", "symbol": "diamond", "label": "Volume Spike (Neutral)"},
    "EXTREME_PRICE_SURGE": {"color": "#06B6D4", "symbol": "star", "label": "Extreme Price Surge"},
    "EXTREME_PRICE_DROP": {"color": "#F43F5E", "symbol": "x", "label": "Extreme Price Drop"},
}

SCREENER_COLS = [
    "trade_date", "ticker", "company_name", "sector", "close", "daily_return_pct",
    "volume", "rolling_avg_vol_20d", "volume_ratio", "vol_zscore", "return_zscore", "anomaly_signal",
]
DETAIL_COLS = [
    "trade_date", "open", "high", "low", "close", "daily_return_pct",
    "volume", "rolling_avg_vol_20d", "volume_ratio", "vol_zscore", "return_zscore", "anomaly_signal",
]


@st.cache_data(ttl=60)
def load_anomalies(
    db_path: str, sql_dir: str, min_days: int, vol_z: float, vol_ratio: float, price_z: float, breakout_pct: float
) -> pd.DataFrame:
    db = MarketDatabase(Path(db_path), Path(sql_dir))
    return db.query_anomalies(AnomalyConfig(min_days, vol_z, vol_ratio, price_z, breakout_pct))


@st.cache_data(ttl=60)
def load_dashboard_meta(db_path: str, sql_dir: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    db = MarketDatabase(Path(db_path), Path(sql_dir))
    return db.query_market_summary(), db.get_recent_runs(limit=30), db.get_dq_logs(limit=300)


def _fmt(val: object, spec: str, suffix: str = "") -> str:
    return f"{format(val, spec)}{suffix}" if pd.notna(val) else "N/A"


def _bar_chart(series: pd.Series, title: str, colors: list[str] | str) -> go.Figure:
    counts = series.value_counts()
    fig = go.Figure(go.Bar(x=counts.index.tolist(), y=counts.values.tolist(), marker_color=colors))
    fig.update_layout(title=title, height=270, margin=dict(l=10, r=10, t=40, b=10), yaxis_title="Days")
    return fig


def build_stock_chart(stock_df: pd.DataFrame, candlestick: bool) -> go.Figure:
    ordered = stock_df.sort_values("trade_date")
    fig = make_subplots(
        rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.06, row_heights=[0.66, 0.34],
        subplot_titles=("Price Action (IDR) & Anomalies", "Volume (Shares) vs 20D Rolling Baseline"),
    )

    if candlestick:
        fig.add_trace(
            go.Candlestick(
                x=ordered["trade_date"], open=ordered["open"], high=ordered["high"],
                low=ordered["low"], close=ordered["close"], name="OHLC",
                increasing_line_color="#10B981", decreasing_line_color="#EF4444",
            ),
            row=1, col=1,
        )
    else:
        fig.add_trace(
            go.Scatter(
                x=ordered["trade_date"], y=ordered["close"], mode="lines", name="Close (IDR)",
                line=dict(color="#3B82F6", width=2),
                hovertemplate="Date: %{x}<br>Close: Rp %{y:,.0f}<extra></extra>",
            ),
            row=1, col=1,
        )

    flagged = ordered.loc[ordered["is_anomaly"] == 1]
    for sig, style in SIGNAL_STYLES.items():
        sub = flagged.loc[flagged["anomaly_signal"] == sig]
        if sub.empty:
            continue
        fig.add_trace(
            go.Scatter(
                x=sub["trade_date"], y=sub["close"], mode="markers", name=style["label"],
                marker=dict(color=style["color"], symbol=style["symbol"], size=12, line=dict(color="#0F172A", width=1)),
                customdata=sub[["daily_return_pct", "volume_ratio", "vol_zscore", "return_zscore"]].values,
                hovertemplate=(
                    f"<b>%{{x}}</b><br>{style['label']}<br>Close: Rp %{{y:,.0f}}<br>"
                    "Return: %{customdata[0]:+.2f}%<br>Vol Ratio: %{customdata[1]:.2f}x<br>"
                    "Vol Z: %{customdata[2]:+.2f} | Ret Z: %{customdata[3]:+.2f}<extra></extra>"
                ),
            ),
            row=1, col=1,
        )

    bar_colors = [SIGNAL_STYLES.get(s, {}).get("color", "#64748B") for s in ordered["anomaly_signal"]]
    fig.add_trace(
        go.Bar(
            x=ordered["trade_date"], y=ordered["volume"], name="Volume",
            marker_color=bar_colors, opacity=0.82,
            hovertemplate="Date: %{x}<br>Volume: %{y:,.0f} shares<extra></extra>",
        ),
        row=2, col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=ordered["trade_date"], y=ordered["rolling_avg_vol_20d"], mode="lines", name="20D Avg Vol",
            line=dict(color="#38BDF8", width=2, dash="dash"),
            hovertemplate="Date: %{x}<br>20D Avg: %{y:,.0f} shares<extra></extra>",
        ),
        row=2, col=1,
    )

    fig.update_layout(
        height=640, hovermode="x unified", xaxis_rangeslider_visible=False,
        legend=dict(orientation="h", yanchor="bottom", y=1.04, xanchor="left", x=0),
        margin=dict(l=10, r=10, t=55, b=10),
    )
    fig.update_yaxes(title_text="Price (IDR)", tickformat=",", row=1, col=1)
    fig.update_yaxes(title_text="Volume (Shares)", row=2, col=1)
    return fig


def main() -> None:
    st.set_page_config(page_title="IHSG Market ETL & Anomaly Screener", page_icon="📈", layout="wide")
    cfg = load_config()
    st.title("📈 IHSG Market Data ETL & Volume Anomaly Screener")
    st.caption("IDX (`.JK`) daily OHLCV • Bronze Raw JSON → Pandas DQ → SQLite → SQL Window Functions → Streamlit")

    if not cfg.database_path.exists():
        st.warning(f"Database not found at `{cfg.database_path}`. Run `python -m src.run_pipeline --mode backfill` first.")
        st.stop()

    with st.sidebar:
        st.header("Screener Controls")
        if st.button("Refresh Database Cache", use_container_width=True):
            st.cache_data.clear()
            st.rerun()

        st.subheader("SQL Anomaly Thresholds")
        anom = cfg.anomaly_detection
        vol_z = st.slider("Volume Z-Score Threshold", 1.0, 5.0, float(anom.volume_zscore_threshold), 0.25)
        vol_ratio = st.slider("Min Volume Ratio (x 20D Avg)", 1.25, 5.0, float(anom.volume_ratio_threshold), 0.25)
        price_z = st.slider("Price Return Z-Score Threshold", 1.5, 5.0, float(anom.price_zscore_threshold), 0.25)
        breakout_pct = st.slider("Directional Return Cutoff (%)", 0.5, 10.0, float(anom.breakout_return_pct), 0.5)

    db_str, sql_str = str(cfg.database_path), str(cfg.sql_dir)
    anomalies_df = load_anomalies(db_str, sql_str, anom.min_baseline_days, vol_z, vol_ratio, price_z, breakout_pct)
    summary_df, runs_df, dq_df = load_dashboard_meta(db_str, sql_str)

    if anomalies_df.empty:
        st.info("`fact_daily_ohlcv` is empty. Run `python -m src.run_pipeline --mode backfill` first.")
        st.stop()

    min_dt = date.fromisoformat(str(anomalies_df["trade_date"].min()))
    max_dt = date.fromisoformat(str(anomalies_df["trade_date"].max()))
    with st.sidebar:
        st.divider()
        st.subheader("Data Filters")
        picked = st.date_input("Trade Date Window", value=(max(min_dt, max_dt - timedelta(days=45)), max_dt), min_value=min_dt, max_value=max_dt)
        start_dt, end_dt = picked if isinstance(picked, tuple) and len(picked) == 2 else (picked[0], picked[0]) if isinstance(picked, tuple) else (picked, picked)

        sectors = sorted(anomalies_df["sector"].dropna().unique())
        sel_sectors = st.multiselect("Sector", sectors, default=sectors)
        tickers = sorted(anomalies_df.loc[anomalies_df["sector"].isin(sel_sectors), "ticker"].unique())
        sel_tickers = st.multiselect("Tickers (.JK)", tickers, default=tickers)
        sel_signals = st.multiselect("Anomaly Signal Types", list(SIGNAL_STYLES), default=list(SIGNAL_STYLES))
        anomalies_only = st.checkbox("Show flagged anomalies only", value=True)

    latest_str = str(anomalies_df["trade_date"].max())
    latest_anoms = int(((anomalies_df["trade_date"] == latest_str) & (anomalies_df["is_anomaly"] == 1)).sum())
    window_df = anomalies_df.loc[
        (anomalies_df["trade_date"] >= start_dt.isoformat())
        & (anomalies_df["trade_date"] <= end_dt.isoformat())
        & anomalies_df["ticker"].isin(sel_tickers)
    ]

    last_status = str(runs_df.iloc[0]["status"]) if not runs_df.empty else "N/A"
    last_mode = str(runs_df.iloc[0]["mode"]) if not runs_df.empty else "-"
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Latest IDX Trade Date", latest_str)
    k2.metric("Tracked Tickers", f"{anomalies_df['ticker'].nunique()}")
    k3.metric("Anomalies (Selected Window)", f"{int((window_df['is_anomaly'] == 1).sum()):,}", delta=f"{latest_anoms} on {latest_str}", delta_color="off")
    k4.metric("Last ETL Run", last_status, delta=f"mode: {last_mode}", delta_color="off")
    st.divider()

    tab_screener, tab_detail, tab_health = st.tabs(
        ["🔍 Volume & Price Anomaly Screener", "📊 Stock Detail & Charts", "🩺 Pipeline Health & Data Quality"]
    )

    with tab_screener:
        screener_df = window_df.loc[window_df["anomaly_signal"].isin(sel_signals)] if anomalies_only else window_df
        st.subheader(f"Screener Results ({start_dt.isoformat()} → {end_dt.isoformat()})")
        st.caption("IDX note: 1 lot = 100 shares. Volumes shown are raw share counts.")

        if screener_df.empty:
            st.info("No rows match current filters. Lower Z-score thresholds or widen the date window.")
        else:
            flagged = screener_df.loc[screener_df["is_anomaly"] == 1]
            if not flagged.empty:
                c1, c2 = st.columns(2)
                sig_colors = [SIGNAL_STYLES.get(s, {}).get("color", "#64748B") for s in flagged["anomaly_signal"].value_counts().index]
                c1.plotly_chart(_bar_chart(flagged["anomaly_signal"], "Anomalies by Signal Type", sig_colors), use_container_width=True)
                c2.plotly_chart(_bar_chart(flagged["ticker"], "Anomalies by IDX Ticker", "#3B82F6"), use_container_width=True)

            st.dataframe(
                screener_df[SCREENER_COLS],
                use_container_width=True,
                hide_index=True,
                column_config={
                    "close": st.column_config.NumberColumn("Close (IDR)", format="Rp %,.0f"),
                    "daily_return_pct": st.column_config.NumberColumn("Daily Return", format="%.2f%%"),
                    "volume": st.column_config.NumberColumn("Volume (Shares)", format="%,d"),
                    "rolling_avg_vol_20d": st.column_config.NumberColumn("20D Avg Vol", format="%,.0f"),
                    "volume_ratio": st.column_config.NumberColumn("Vol Ratio", format="%.2fx"),
                    "vol_zscore": st.column_config.NumberColumn("Vol Z-Score", format="%.2f"),
                    "return_zscore": st.column_config.NumberColumn("Return Z-Score", format="%.2f"),
                },
            )
            st.download_button(
                "Download Filtered Results as CSV",
                data=screener_df[SCREENER_COLS].to_csv(index=False).encode("utf-8"),
                file_name=f"ihsg_anomalies_{start_dt.isoformat()}_{end_dt.isoformat()}.csv",
                mime="text/csv",
            )

    with tab_detail:
        c1, c2 = st.columns([2, 1])
        chosen = c1.selectbox("Select IDX Stock", sorted(anomalies_df["ticker"].unique()))
        candlestick = c2.radio("Price Chart Style", ["Line (Close)", "Candlestick (OHLC)"], horizontal=True) == "Candlestick (OHLC)"

        stock_df = anomalies_df.loc[anomalies_df["ticker"] == chosen]
        latest_row = stock_df.sort_values("trade_date", ascending=False).iloc[0]
        st.subheader(f"{chosen} — {latest_row['company_name']} ({latest_row['sector']})")

        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Latest Close", f"Rp {latest_row['close']:,.0f}", delta=_fmt(latest_row["daily_return_pct"], "+.2f", "%"))
        m2.metric("Latest Volume", f"{int(latest_row['volume']):,}")
        m3.metric("Vol Ratio / Z-Score", f"{_fmt(latest_row['volume_ratio'], '.2f', 'x')} (Z={_fmt(latest_row['vol_zscore'], '+.2f')})")
        m4.metric("Total Flagged Days", f"{int((stock_df['is_anomaly'] == 1).sum())}")

        st.plotly_chart(build_stock_chart(stock_df, candlestick), use_container_width=True)
        stock_anoms = stock_df.loc[stock_df["is_anomaly"] == 1].sort_values("trade_date", ascending=False)
        if stock_anoms.empty:
            st.info(f"No anomalies detected for {chosen} under current thresholds.")
        else:
            st.dataframe(stock_anoms[DETAIL_COLS], use_container_width=True, hide_index=True)

    with tab_health:
        st.subheader("Data Coverage per IDX Stock")
        if summary_df.empty:
            st.info("No market summary rows available.")
        else:
            st.dataframe(
                summary_df,
                use_container_width=True,
                hide_index=True,
                column_config={
                    "latest_close": st.column_config.NumberColumn("Latest Close", format="Rp %,.0f"),
                    "latest_volume": st.column_config.NumberColumn("Latest Volume", format="%,d"),
                    "latest_return_pct": st.column_config.NumberColumn("Latest Return", format="%.2f%%"),
                },
            )

        st.subheader("Recent ETL Runs (`etl_runs`)")
        if runs_df.empty:
            st.info("No ETL runs logged yet.")
        else:
            st.dataframe(runs_df, use_container_width=True, hide_index=True)
            st.subheader("Data Quality Logs (`data_quality_logs`)")
            f1, f2 = st.columns([2, 1])
            sel_run = f1.selectbox("Filter by Run ID", ["All Recent Runs"] + runs_df["run_id"].tolist())
            sel_status = f2.multiselect("Status", ["FAIL", "WARNING", "INFO", "PASS"], default=["FAIL", "WARNING", "INFO", "PASS"])
            filtered_dq = dq_df.loc[dq_df["status"].isin(sel_status)]
            if sel_run != "All Recent Runs":
                filtered_dq = filtered_dq.loc[filtered_dq["run_id"] == sel_run]
            st.dataframe(filtered_dq, use_container_width=True, hide_index=True) if not filtered_dq.empty else st.info("No matching DQ logs.")


if __name__ == "__main__":
    main()
