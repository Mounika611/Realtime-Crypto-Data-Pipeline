# Real-Time Multi-Asset Crypto Data Pipeline

A real-time streaming market data pipeline and live analytics dashboard built with **Python**, **Coinbase WebSockets**, **SQLite**, **Plotly**, and **Streamlit**. It ingests live ticker feeds for BTC-USD, ETH-USD, and SOL-USD, computes bounded sliding-window moving averages and volatility alerts, persists data via a thread-safe producer-consumer queue, and renders live analytics in Streamlit.

## Architecture & Data Flow
- **Ingestion (ingestion_engine.py):** Connects to wss://ws-feed.exchange.coinbase.com and subscribes to live ticker streams for BTC-USD, ETH-USD, and SOL-USD with automatic reconnect backoff.
- **Sliding Window & Alerts:** Uses collections.defaultdict(lambda: deque(maxlen=50)) for O(1) rolling-average updates and flags volatility spikes exceeding a 0.5% deviation from the rolling mean.
- **Producer-Consumer Persistence:** Pushes price and alert tasks onto a thread-safe queue.Queue() consumed by a dedicated database_worker thread writing to market_data.db.
- **Live Dashboard (app.py):** Uses @st.fragment(run_every=2) to refresh KPI metrics, price vs. rolling average Plotly charts, alerts, and raw tick tables.

## Database Schema (market_data.db)
- **asset_prices:** id (INTEGER PK), asset (TEXT), timestamp (TEXT), price (REAL), rolling_avg (REAL).
- **alerts:** id (INTEGER PK), asset (TEXT), timestamp (TEXT), message (TEXT).

## Key Engineering Choices
- **Producer-Consumer Decoupling:** Separates network I/O from SQLite disk commits using a thread-safe queue to eliminate database lock contention.
- **Bounded Sliding Window:** Uses collections.deque(maxlen=50) for O(1) appends and automatic eviction of old ticks.
- **Targeted UI Refresh:** Uses Streamlit fragments to refresh charts every 2 seconds without reloading the entire page.

## Run Locally
1. pip install -r requirements.txt
2. python ingestion_engine.py
3. python -m streamlit run app.py
