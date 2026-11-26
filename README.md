# ⚡ Real-Time Multi-Asset Crypto Data Pipeline

A real-time streaming market data pipeline and live analytics dashboard built with **Python**, **Coinbase WebSockets**, **SQLite**, **Plotly**, and **Streamlit**.

## Architecture & Data Flow

1. **WebSocket Ingestion (ingestion_engine.py):** Connects to `wss://ws-feed.exchange.coinbase.com` and subscribes to live ticker streams for `BTC-USD`, `ETH-USD`, and `SOL-USD` with automatic reconnect backoff.
2. **Sliding Window & Volatility Detection:** Uses `collections.defaultdict(lambda: deque(maxlen=50))` to compute real-time rolling averages and flag >0.5% price deviations.
3. **Producer-Consumer SQLite Persistence:** Pushes price ticks and volatility alerts onto a thread-safe `queue.Queue()` consumed by a dedicated `database_worker` thread writing to `asset_prices` and `alerts` in `market_data.db`.
4. **Live Dashboard (pp.py):** Uses `@st.fragment(run_every=2)` to refresh metrics, Plotly time-series charts, volatility alerts, and raw tick tables.

## How to Run Locally

1. **Install dependencies:**
   ``powershell
   pip install -r requirements.txt
   ``n2. **Start the WebSocket ingestion engine (Terminal 1):**
   ``powershell
   python ingestion_engine.py
   ``n3. **Launch the Streamlit dashboard (Terminal 2):**
   ``powershell
   python -m streamlit run app.py
   ``
