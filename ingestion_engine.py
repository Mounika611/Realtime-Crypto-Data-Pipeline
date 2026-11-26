import json
import queue
import sqlite3
import threading
import time
from collections import defaultdict, deque
from datetime import datetime
import websocket

DB_NAME = "market_data.db"
ASSETS = ["BTC-USD", "ETH-USD", "SOL-USD"]
write_queue = queue.Queue()
price_windows = defaultdict(lambda: deque(maxlen=50))


def init_db() -> None:
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS asset_prices (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            price REAL NOT NULL,
            rolling_avg REAL NOT NULL
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            message TEXT NOT NULL
        )
    """)
    conn.commit()
    conn.close()


def database_worker() -> None:
    conn = sqlite3.connect(DB_NAME, check_same_thread=False)
    cursor = conn.cursor()
    while True:
        task = write_queue.get()
        if task is None:
            write_queue.task_done()
            break
        try:
            task_type, data = task
            if task_type == "price":
                asset, timestamp, price, rolling_avg = data
                cursor.execute(
                    "INSERT INTO asset_prices (asset, timestamp, price, rolling_avg) "
                    "VALUES (?, ?, ?, ?)",
                    (asset, timestamp, price, rolling_avg),
                )
            elif task_type == "alert":
                asset, timestamp, message = data
                cursor.execute(
                    "INSERT INTO alerts (asset, timestamp, message) VALUES (?, ?, ?)",
                    (asset, timestamp, message),
                )
            conn.commit()
        finally:
            write_queue.task_done()
    conn.close()


def on_message(ws, message: str) -> None:
    data = json.loads(message)
    if "price" in data and "product_id" in data:
        asset = data["product_id"]
        price = float(data["price"])
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

        window = price_windows[asset]
        window.append(price)
        rolling_avg = sum(window) / len(window)

        print(f"[{asset}] Price: ${price:,.2f} | 50-Tick Avg: ${rolling_avg:,.2f}")
        write_queue.put(("price", (asset, timestamp, price, rolling_avg)))

        if len(window) >= 5 and abs(price - rolling_avg) > (0.005 * rolling_avg):
            alert_msg = f"Volatility spike (>0.5% vs MA) for {asset} at ${price:,.2f}"
            write_queue.put(("alert", (asset, timestamp, alert_msg)))


def on_error(ws, error) -> None:
    print(f"WebSocket error: {error}")


def on_close(ws, close_status_code, close_msg) -> None:
    print(f"WebSocket closed ({close_status_code}). Reconnecting...")


def on_open(ws) -> None:
    print(f"Connected to Coinbase WebSocket. Subscribing to {ASSETS}...")
    subscribe_msg = {
        "type": "subscribe",
        "channels": [{"name": "ticker", "product_ids": ASSETS}],
    }
    ws.send(json.dumps(subscribe_msg))


def run_websocket() -> None:
    init_db()
    db_thread = threading.Thread(target=database_worker, daemon=True)
    db_thread.start()

    ws_url = "wss://ws-feed.exchange.coinbase.com"
    while True:
        try:
            ws = websocket.WebSocketApp(
                ws_url,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as exc:
            print(f"Connection error: {exc}. Retrying in 5 seconds...")
        time.sleep(5)


if __name__ == "__main__":
    run_websocket()
