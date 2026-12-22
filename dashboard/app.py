"""Interactive Streamlit Dashboard: IHSG Volume & Price Anomaly Screener.

Launch from the project root directory (after running the ETL pipeline):
    streamlit run dashboard/app.py

WHY the dashboard queries SQLite via `src.db` + `.sql` files directly:
  - Keeps business logic (window functions, rolling baselines, Z-scores) in the
    analytical SQL layer instead of re-implementing calculations inside UI code.
  - Adjusting threshold sliders in the sidebar dynamically passes parameters
    into `sql/analytics/volume_price_anomalies.sql`.
"""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

# Ensure the project root is importable regardless of where `streamlit run` is invoked.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import AnomalyConfig, load_config  # noqa: E402
from src.db import MarketDatabase  # noqa: E402

SIGNAL_STYLES: dict[str, dict[str, str]] = {
    "UNUSUAL_VOLUME_BREAKOUT": {"color": "#10B981", "symbol": "triangle-up", "label": "Volume Breakout"},
    "HIGH_VOLUME_SELLOFF": {"color": "#EF4444", "symbol": "triangle-down", "label": "High-Vol Selloff"},
    "VOLUME_SPIKE_NEUTRAL": {"color": "#F59E0B", "symbol": "diamond", "label": "Volume Spike (Neutral)"},
    "EXTREME_PRICE_SURGE": {"color": "#06B6D4", "symbol": "star", "label": "Extreme Price Surge"},
    "EXTREME_PRICE_DROP": {"color": "#F43F5E", "symbol": "x", "label": "Extreme Price Drop"},
}


@st.cache_data(ttl=60)
def load_anomalies(
    db_path_str: str,
    sql_dir_str: str,
    min_baseline_days: int,
    vol_zscore_threshold: float,
    vol_ratio_threshold: float,
    price_zscore_threshold: float,
    breakout_return_pct: float,
) -> pd.DataFrame:
    """Query analytical SQL results with Streamlit caching keyed on primitive params."""
    db = MarketDatabase(Path(db_path_str), Path(sql_dir_str))
    anomaly_cfg = AnomalyConfig(
        min_baseline_days=min_baseline_days,
        volume_zscore_threshold=vol_zscore_threshold,
        volume_ratio_threshold=vol_ratio_threshold,
        price_zscore_threshold=price_zscore_threshold,
        breakout_return_pct=breakout_return_pct,
    )
    return db.query_anomalies(anomaly_cfg)


@st.cache_data(ttl=60)
def load_market_summary(db_path_str: str, sql_dir_str: str) -> pd.DataFrame:
    db = MarketDatabase(Path(db_path_str), Path(sql_dir_str))
    return db.query_market_summary()


@st.cache_data(ttl=60)
def load_pipeline_health(db_path_str: str, sql_dir_str: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    db = MarketDatabase(Path(db_path_str), Path(sql_dir_str))
    runs_df = db.get_recent_runs(limit=30)
    dq_df = db.get_dq_logs(limit=300)
    return runs_df, dq_df


def build_stock_chart(stock_df: pd.DataFrame, chart_style: str) -> go.Figure:
    """Create a synchronized dual-panel Price + Volume Plotly chart with anomaly markers."""
    ordered = stock_df.sort_values("trade_date", ascending=True).copy()

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.06,
        row_heights=[0.66, 0.34],
        subplot_titles=("Price Action (IDR) & Detected Anomalies", "Daily Volume (Shares) vs 20-Day Rolling Baseline"),
    )

    # Top panel: Price series (Line or Candlestick)
    if chart_style == "Candlestick (OHLC)":
        fig.add_trace(
            go.Candlestick(
                x=ordered["trade_date"],
                open=ordered["open"],
                high=ordered["high"],
                low=ordered["low"],
                close=ordered["close"],
                name="OHLC",
                increasing_line_color="#10B981",
                decreasing_line_color="#EF4444",
            ),
            row=1,
            col=1,
        )
    else:
        fig.add_trace(
            go.Scatter(
                x=ordered["trade_date"],
                y=ordered["close"],
                mode="lines",
                name="Close (IDR)",
                line=dict(color="#3B82F6", width=2),
                hovertemplate="Date: %{x}<br>Close: Rp %{y:,.0f}<extra></extra>",
            ),
            row=1,
            col=1,
        )

    # Overlay anomaly markers by signal category so the user sees exact trigger points
    anomalies_only = ordered.loc[ordered["is_anomaly"] == 1]
    for signal_key, style in SIGNAL_STYLES.items():
        subset = anomalies_only.loc[anomalies_only["anomaly_signal"] == signal_key]
        if subset.empty:
            continue
        customdata = subset[["daily_return_pct", "volume_ratio", "vol_zscore", "return_zscore"]].values
        fig.add_trace(
            go.Scatter(
                x=subset["trade_date"],
                y=subset["close"],
                mode="markers",
                name=style["label"],
                marker=dict(
                    color=style["color"],
                    symbol=style["symbol"],
                    size=12,
                    line=dict(color="#0F172A", width=1),
                ),
                customdata=customdata,
                hovertemplate=(
                    "<b>%{x}</b><br>"
                    f"Signal: {style['label']}<br>"
                    "Close: Rp %{y:,.0f}<br>"
                    "Daily Return: %{customdata[0]:+.2f}%<br>"
                    "Vol Ratio: %{customdata[1]:.2f}x<br>"
                    "Vol Z-Score: %{customdata[2]:+.2f}<br>"
                    "Return Z-Score: %{customdata[3]:+.2f}"
                    "<extra></extra>"
                ),
            ),
            row=1,
            col=1,
        )

    # Bottom panel: Daily volume bars colored by anomaly status
    bar_colors = [
        SIGNAL_STYLES[sig]["color"] if sig in SIGNAL_STYLES else "#64748B"
        for sig in ordered["anomaly_signal"]
    ]
    fig.add_trace(
        go.Bar(
            x=ordered["trade_date"],
            y=ordered["volume"],
            name="Daily Volume",
            marker_color=bar_colors,
            opacity=0.82,
            hovertemplate="Date: %{x}<br>Volume: %{y:,.0f} shares<extra></extra>",
        ),
        row=2,
        col=1,
    )

    # 20-day rolling baseline overlay (strictly excluding current day)
    fig.add_trace(
        go.Scatter(
            x=ordered["trade_date"],
            y=ordered["rolling_avg_vol_20d"],
            mode="lines",
            name="20D Rolling Avg Vol",
            line=dict(color="#38BDF8", width=2, dash="dash"),
            hovertemplate="Date: %{x}<br>20D Avg Vol: %{y:,.0f} shares<extra></extra>",
        ),
        row=2,
        col=1,
    )

    fig.update_layout(
        height=640,
        hovermode="x unified",
        xaxis_rangeslider_visible=False,
        legend=dict(orientation="h", yanchor="bottom", y=1.04, xanchor="left", x=0),
        margin=dict(l=10, r=10, t=55, b=10),
    )
    fig.update_yaxes(title_text="Price (IDR)", tickformat=",", row=1, col=1)
    fig.update_yaxes(title_text="Volume (Shares)", row=2, col=1)
    return fig


def main() -> None:
    st.set_page_config(
        page_title="IHSG Market ETL & Anomaly Screener",
        page_icon="📈",
        layout="wide",
    )

    config = load_config()
    st.title("📈 IHSG Market Data ETL & Volume Anomaly Screener")
    st.caption(
        "Indonesian Stock Exchange (IDX / `.JK`) daily OHLCV pipeline • "
        "Bronze Raw JSON → Pandas DQ → SQLite → SQL Window Functions → Streamlit"
    )

    if not config.database_path.exists():
        st.warning(
            f"SQLite database not found at `{config.database_path}`.\n\n"
            "Run the initial backfill pipeline first from your PowerShell terminal:\n"
            "```powershell\npython -m src.run_pipeline --mode backfill\n```"
        )
        st.stop()

    # -------------------------------------------------------------------------
    # Sidebar Controls (Dynamic SQL Thresholds & Filters)
    # -------------------------------------------------------------------------
    with st.sidebar:
        st.header("Screener Controls")
        if st.button("Refresh Database Cache", use_container_width=True):
            st.cache_data.clear()
            st.rerun()

        st.subheader("SQL Anomaly Thresholds")
        st.caption("Values feed directly into `sql/analytics/volume_price_anomalies.sql`.")
        vol_z_thresh = st.slider(
            "Volume Z-Score Threshold",
            min_value=1.0,
            max_value=5.0,
            value=float(config.anomaly_detection.volume_zscore_threshold),
            step=0.25,
        )
        vol_ratio_thresh = st.slider(
            "Min Volume Ratio (x 20D Avg)",
            min_value=1.25,
            max_value=5.0,
            value=float(config.anomaly_detection.volume_ratio_threshold),
            step=0.25,
        )
        price_z_thresh = st.slider(
            "Price Return Z-Score Threshold",
            min_value=1.5,
            max_value=5.0,
            value=float(config.anomaly_detection.price_zscore_threshold),
            step=0.25,
        )
        breakout_ret_pct = st.slider(
            "Directional Return Cutoff (%)",
            min_value=0.5,
            max_value=10.0,
            value=float(config.anomaly_detection.breakout_return_pct),
            step=0.5,
        )

    db_path_str = str(config.database_path)
    sql_dir_str = str(config.sql_dir)

    anomalies_df = load_anomalies(
        db_path_str=db_path_str,
        sql_dir_str=sql_dir_str,
        min_baseline_days=config.anomaly_detection.min_baseline_days,
        vol_zscore_threshold=vol_z_thresh,
        vol_ratio_threshold=vol_ratio_thresh,
        price_zscore_threshold=price_z_thresh,
        breakout_return_pct=breakout_ret_pct,
    )
    summary_df = load_market_summary(db_path_str, sql_dir_str)
    runs_df, dq_df = load_pipeline_health(db_path_str, sql_dir_str)

    if anomalies_df.empty:
        st.info("The database exists, but `fact_daily_ohlcv` currently has 0 rows. Run the ETL backfill first.")
        st.stop()

    # Additional sidebar filters populated from actual DB contents
    min_trade_dt = date.fromisoformat(str(anomalies_df["trade_date"].min()))
    max_trade_dt = date.fromisoformat(str(anomalies_df["trade_date"].max()))
    default_start_dt = max(min_trade_dt, max_trade_dt - timedelta(days=45))

    with st.sidebar:
        st.divider()
        st.subheader("Data Filters")
        date_selection = st.date_input(
            "Trade Date Window",
            value=(default_start_dt, max_trade_dt),
            min_value=min_trade_dt,
            max_value=max_trade_dt,
        )
        if isinstance(date_selection, tuple) and len(date_selection) == 2:
            start_dt, end_dt = date_selection
        elif isinstance(date_selection, tuple) and len(date_selection) == 1:
            start_dt = end_dt = date_selection[0]
        else:
            start_dt = end_dt = date_selection

        all_sectors = sorted(anomalies_df["sector"].dropna().unique().tolist())
        selected_sectors = st.multiselect("Sector", options=all_sectors, default=all_sectors)

        sector_tickers = sorted(
            anomalies_df.loc[anomalies_df["sector"].isin(selected_sectors), "ticker"].unique().tolist()
        )
        selected_tickers = st.multiselect("Tickers (.JK)", options=sector_tickers, default=sector_tickers)

        available_signals = list(SIGNAL_STYLES.keys())
        selected_signals = st.multiselect(
            "Anomaly Signal Types",
            options=available_signals,
            default=available_signals,
        )
        anomalies_only = st.checkbox("Show flagged anomalies only", value=True)

    # -------------------------------------------------------------------------
    # Top-Level KPI Strip
    # -------------------------------------------------------------------------
    latest_date_str = str(anomalies_df["trade_date"].max())
    latest_day_anomalies = int(
        ((anomalies_df["trade_date"] == latest_date_str) & (anomalies_df["is_anomaly"] == 1)).sum()
    )

    window_mask = (
        (anomalies_df["trade_date"] >= start_dt.isoformat())
        & (anomalies_df["trade_date"] <= end_dt.isoformat())
        & (anomalies_df["ticker"].isin(selected_tickers))
    )
    window_df = anomalies_df.loc[window_mask].copy()
    window_anomaly_count = int((window_df["is_anomaly"] == 1).sum())

    last_run_status = str(runs_df.iloc[0]["status"]) if not runs_df.empty else "N/A"
    last_run_mode = str(runs_df.iloc[0]["mode"]) if not runs_df.empty else "-"

    kpi1, kpi2, kpi3, kpi4 = st.columns(4)
    kpi1.metric("Latest IDX Trade Date", latest_date_str)
    kpi2.metric("Tracked Tickers", f"{anomalies_df['ticker'].nunique()}")
    kpi3.metric(
        "Anomalies (Selected Window)",
        f"{window_anomaly_count:,}",
        delta=f"{latest_day_anomalies} on {latest_date_str}",
        delta_color="off",
    )
    kpi4.metric("Last ETL Run", last_run_status, delta=f"mode: {last_run_mode}", delta_color="off")

    st.divider()

    # -------------------------------------------------------------------------
    # Main Navigation Tabs
    # -------------------------------------------------------------------------
    tab_screener, tab_detail, tab_health = st.tabs(
        [
            "🔍 Volume & Price Anomaly Screener",
            "📊 Stock Detail & Charts",
            "🩺 Pipeline Health & Data Quality",
        ]
    )

    # === TAB 1: ANOMALY SCREENER ===
    with tab_screener:
        if anomalies_only:
            screener_df = window_df.loc[window_df["anomaly_signal"].isin(selected_signals)].copy()
        else:
            screener_df = window_df.copy()

        st.subheader(
            f"Screener Results ({start_dt.isoformat()} → {end_dt.isoformat()})"
        )
        st.caption(
            "Note: On IDX, 1 lot = 100 shares. Volumes shown are raw share counts from Yahoo Finance."
        )

        if screener_df.empty:
            st.info(
                "No records match your current filters. Try lowering the Z-score threshold, "
                "widening the date window, or unchecking 'Show flagged anomalies only'."
            )
        else:
            # Visual breakdown of anomalies in the selected window
            flagged_in_view = screener_df.loc[screener_df["is_anomaly"] == 1]
            if not flagged_in_view.empty:
                c1, c2 = st.columns(2)
                with c1:
                    sig_counts = (
                        flagged_in_view["anomaly_signal"]
                        .value_counts()
                        .reset_index()
                    )
                    sig_counts.columns = ["anomaly_signal", "count"]
                    fig_sig = go.Figure(
                        go.Bar(
                            x=sig_counts["anomaly_signal"],
                            y=sig_counts["count"],
                            marker_color=[
                                SIGNAL_STYLES.get(s, {}).get("color", "#64748B")
                                for s in sig_counts["anomaly_signal"]
                            ],
                        )
                    )
                    fig_sig.update_layout(
                        title="Anomalies by Signal Type",
                        height=280,
                        margin=dict(l=10, r=10, t=40, b=10),
                        yaxis_title="Days",
                    )
                    st.plotly_chart(fig_sig, use_container_width=True)

                with c2:
                    ticker_counts = (
                        flagged_in_view["ticker"]
                        .value_counts()
                        .reset_index()
                    )
                    ticker_counts.columns = ["ticker", "count"]
                    fig_tkr = go.Figure(
                        go.Bar(
                            x=ticker_counts["ticker"],
                            y=ticker_counts["count"],
                            marker_color="#3B82F6",
                        )
                    )
                    fig_tkr.update_layout(
                        title="Anomalies by IDX Ticker",
                        height=280,
                        margin=dict(l=10, r=10, t=40, b=10),
                        yaxis_title="Days",
                    )
                    st.plotly_chart(fig_tkr, use_container_width=True)

            display_cols = [
                "trade_date",
                "ticker",
                "company_name",
                "sector",
                "close",
                "daily_return_pct",
                "volume",
                "rolling_avg_vol_20d",
                "volume_ratio",
                "vol_zscore",
                "return_zscore",
                "anomaly_signal",
            ]
            st.dataframe(
                screener_df[display_cols],
                use_container_width=True,
                hide_index=True,
                column_config={
                    "trade_date": st.column_config.TextColumn("Trade Date"),
                    "ticker": st.column_config.TextColumn("Ticker"),
                    "company_name": st.column_config.TextColumn("Company"),
                    "sector": st.column_config.TextColumn("Sector"),
                    "close": st.column_config.NumberColumn("Close (IDR)", format="Rp %,.0f"),
                    "daily_return_pct": st.column_config.NumberColumn("Daily Return", format="%.2f%%"),
                    "volume": st.column_config.NumberColumn("Volume (Shares)", format="%,d"),
                    "rolling_avg_vol_20d": st.column_config.NumberColumn("20D Avg Vol", format="%,.0f"),
                    "volume_ratio": st.column_config.NumberColumn("Vol Ratio", format="%.2fx"),
                    "vol_zscore": st.column_config.NumberColumn("Vol Z-Score", format="%.2f"),
                    "return_zscore": st.column_config.NumberColumn("Return Z-Score", format="%.2f"),
                    "anomaly_signal": st.column_config.TextColumn("Signal"),
                },
            )

            csv_bytes = screener_df[display_cols].to_csv(index=False).encode("utf-8")
            st.download_button(
                label="Download Filtered Results as CSV",
                data=csv_bytes,
                file_name=f"ihsg_anomalies_{start_dt.isoformat()}_{end_dt.isoformat()}.csv",
                mime="text/csv",
            )

    # === TAB 2: STOCK DETAIL & ANOMALY CHART ===
    with tab_detail:
        ticker_options = sorted(anomalies_df["ticker"].unique().tolist())
        ctrl1, ctrl2 = st.columns([2, 1])
        with ctrl1:
            chosen_ticker = st.selectbox("Select IDX Stock", options=ticker_options)
        with ctrl2:
            chart_style = st.radio(
                "Price Chart Style",
                options=["Line (Close)", "Candlestick (OHLC)"],
                horizontal=True,
            )

        stock_df = anomalies_df.loc[anomalies_df["ticker"] == chosen_ticker].copy()
        latest_row = stock_df.sort_values("trade_date", ascending=False).iloc[0]

        st.subheader(f"{chosen_ticker} — {latest_row['company_name']} ({latest_row['sector']})")

        m1, m2, m3, m4 = st.columns(4)
        ret_label = (
            f"{latest_row['daily_return_pct']:+.2f}%"
            if pd.notna(latest_row["daily_return_pct"])
            else "N/A"
        )
        vr_label = (
            f"{latest_row['volume_ratio']:.2f}x"
            if pd.notna(latest_row["volume_ratio"])
            else "N/A"
        )
        vz_label = (
            f"{latest_row['vol_zscore']:+.2f}"
            if pd.notna(latest_row["vol_zscore"])
            else "N/A"
        )
        m1.metric("Latest Close", f"Rp {latest_row['close']:,.0f}", delta=ret_label)
        m2.metric("Latest Volume", f"{int(latest_row['volume']):,}")
        m3.metric("Latest Vol Ratio / Z-Score", f"{vr_label} (Z={vz_label})")
        m4.metric("Total Flagged Days", f"{int((stock_df['is_anomaly'] == 1).sum())}")

        fig_stock = build_stock_chart(stock_df, chart_style=chart_style)
        st.plotly_chart(fig_stock, use_container_width=True)

        st.markdown("#### Detected Anomaly History for Selected Stock")
        stock_anomalies = stock_df.loc[stock_df["is_anomaly"] == 1].sort_values(
            "trade_date", ascending=False
        )
        if stock_anomalies.empty:
            st.info(f"No anomalies detected for {chosen_ticker} under the current Z-score thresholds.")
        else:
            detail_cols = [
                "trade_date",
                "open",
                "high",
                "low",
                "close",
                "daily_return_pct",
                "volume",
                "rolling_avg_vol_20d",
                "volume_ratio",
                "vol_zscore",
                "return_zscore",
                "anomaly_signal",
            ]
            st.dataframe(stock_anomalies[detail_cols], use_container_width=True, hide_index=True)

    # === TAB 3: PIPELINE HEALTH & DATA QUALITY ===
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

        st.subheader("Recent ETL Pipeline Runs (`etl_runs`)")
        if runs_df.empty:
            st.info("No ETL runs logged yet.")
        else:
            st.dataframe(runs_df, use_container_width=True, hide_index=True)

            st.subheader("Automated Data Quality Audit Logs (`data_quality_logs`)")
            run_ids = ["All Recent Runs"] + runs_df["run_id"].tolist()
            f1, f2 = st.columns([2, 1])
            with f1:
                selected_run_id = st.selectbox("Filter by Run ID", options=run_ids)
            with f2:
                status_filter = st.multiselect(
                    "Check Status",
                    options=["FAIL", "WARNING", "INFO", "PASS"],
                    default=["FAIL", "WARNING", "INFO", "PASS"],
                )

            filtered_dq = dq_df.copy()
            if selected_run_id != "All Recent Runs":
                filtered_dq = filtered_dq.loc[filtered_dq["run_id"] == selected_run_id]
            filtered_dq = filtered_dq.loc[filtered_dq["status"].isin(status_filter)]

            if filtered_dq.empty:
                st.info("No data quality log entries match the selected filters.")
            else:
                st.dataframe(filtered_dq, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()
