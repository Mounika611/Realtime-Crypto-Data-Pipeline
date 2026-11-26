import sqlite3
import pandas as pd
import plotly.express as px
import streamlit as st

DB_NAME = "market_data.db"

st.set_page_config(
    page_title="Real-Time Crypto Pipeline", page_icon="⚡", layout="wide"
)

st.sidebar.header("Pipeline Controls")
asset = st.sidebar.selectbox("Select Asset", ["BTC-USD", "ETH-USD", "SOL-USD"])
limit = st.sidebar.slider("Sliding Window Depth (Ticks)", 10, 200, 30)

st.title("⚡ Real-Time Multi-Asset Crypto Data Pipeline")
st.markdown(
    "Sub-second Coinbase WebSocket ingestion, `deque` sliding-window analytics, "
    "thread-safe SQLite persistence, and live Plotly visualization."
)


@st.cache_data(ttl=1, show_spinner=False)
def load_prices(selected_asset: str, row_limit: int) -> pd.DataFrame:
    try:
        conn = sqlite3.connect(DB_NAME)
        query = (
            "SELECT timestamp, price, rolling_avg, asset FROM asset_prices "
            "WHERE asset = ? ORDER BY id DESC LIMIT ?"
        )
        df = pd.read_sql(query, conn, params=(selected_asset, row_limit))
        conn.close()
        return df
    except Exception:
        return pd.DataFrame(columns=["timestamp", "price", "rolling_avg", "asset"])


@st.cache_data(ttl=2, show_spinner=False)
def load_alerts(selected_asset: str) -> pd.DataFrame:
    try:
        conn = sqlite3.connect(DB_NAME)
        query = (
            "SELECT timestamp, message FROM alerts "
            "WHERE asset = ? ORDER BY id DESC LIMIT 10"
        )
        df = pd.read_sql(query, conn, params=(selected_asset,))
        conn.close()
        return df
    except Exception:
        return pd.DataFrame(columns=["timestamp", "message"])


@st.fragment(run_every=2)
def render_dashboard():
    df = load_prices(asset, limit)
    alerts_df = load_alerts(asset)

    if df.empty:
        st.warning(
            f"No price ticks found for {asset} yet. Start the ingestion engine "
            "in a separate terminal with `python ingestion_engine.py`."
        )
        return

    df = df.iloc[::-1].reset_index(drop=True)
    latest_price = float(df["price"].iloc[-1])
    prev_price = float(df["price"].iloc[-2]) if len(df) > 1 else latest_price
    latest_avg = float(df["rolling_avg"].iloc[-1])
    delta = latest_price - prev_price

    col1, col2, col3 = st.columns(3)
    with col1:
        st.metric(
            label=f"{asset} Latest Price",
            value=f"${latest_price:,.2f}",
            delta=f"${delta:+,.2f}",
        )
    with col2:
        st.metric(label="Sliding Window Avg", value=f"${latest_avg:,.2f}")
    with col3:
        st.metric(label="Ticks Loaded", value=len(df))

    st.subheader(f"Live Price vs. Rolling Average ({asset})")
    fig = px.line(
        df,
        x="timestamp",
        y=["price", "rolling_avg"],
        markers=True,
        title=f"Real-Time Ticks for {asset}",
    )
    fig.update_layout(xaxis_title="Timestamp", yaxis_title="Price (USD)")
    st.plotly_chart(fig, use_container_width=True)

    if not alerts_df.empty:
        st.subheader("Recent Volatility Alerts (>0.5% Deviation)")
        st.dataframe(alerts_df, use_container_width=True, hide_index=True)

    with st.expander("View Raw Database Ticks"):
        st.dataframe(df, use_container_width=True)


render_dashboard()
