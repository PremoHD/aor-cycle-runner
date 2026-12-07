#!/usr/bin/env python3
"""
Web Cycle Runner & HTTP Status Server
Polls AOR benchmark data (when yfinance is reachable), records cycle ticks in SQLite,
and exposes JSON status/history endpoints over HTTP.
"""

import io
import json
import sqlite3
import threading
import time
import urllib.parse
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import yfinance as yf

DB_PATH = "/tmp/appdata/app.db"
HOST = "0.0.0.0"
PORT = 8080
CYCLE_INTERVAL_SECONDS = 30


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS web_cycles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cycled_at TEXT NOT NULL,
            ticker TEXT NOT NULL,
            quote_status TEXT NOT NULL,
            close_price REAL,
            detail TEXT
        )
        """
    )
    conn.commit()


def run_single_cycle(db_path: str = DB_PATH, ticker: str = "AOR") -> dict:
    cycled_at = datetime.now(timezone.utc).isoformat()
    buf = io.StringIO()
    close_price = None
    quote_status = "unavailable"
    detail = "No data returned"

    try:
        with redirect_stdout(buf), redirect_stderr(buf):
            hist = yf.Ticker(ticker).history(period="1d", timeout=10)
        if not hist.empty:
            close_price = float(hist.iloc[-1]["Close"])
            quote_status = "available"
            detail = f"Latest {ticker} close={close_price:.4f}"
    except Exception as exc:
        quote_status = "error"
        detail = str(exc)

    with sqlite3.connect(db_path, timeout=30) as conn:
        init_db(conn)
        conn.execute(
            """
            INSERT INTO web_cycles (cycled_at, ticker, quote_status, close_price, detail)
            VALUES (?, ?, ?, ?, ?)
            """,
            (cycled_at, ticker, quote_status, close_price, detail),
        )
        conn.commit()

    return {
        "cycled_at": cycled_at,
        "ticker": ticker,
        "quote_status": quote_status,
        "close_price": close_price,
        "detail": detail,
    }


def background_cycle_loop(interval: int = CYCLE_INTERVAL_SECONDS) -> None:
    while True:
        try:
            run_single_cycle()
        except Exception as exc:
            print(f"[cycle-error] {exc}", flush=True)
        time.sleep(interval)


class CycleHandler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        if path == "/health":
            self._send_json(200, {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()})
        elif path == "/cycle":
            result = run_single_cycle()
            self._send_json(200, {"triggered": True, "cycle": result})
        elif path == "/status":
            with sqlite3.connect(DB_PATH, timeout=30) as conn:
                init_db(conn)
                rows = conn.execute(
                    """
                    SELECT id, cycled_at, ticker, quote_status, close_price, detail
                    FROM web_cycles
                    ORDER BY id DESC
                    LIMIT 25
                    """
                ).fetchall()
            records = [
                {
                    "id": r[0],
                    "cycled_at": r[1],
                    "ticker": r[2],
                    "quote_status": r[3],
                    "close_price": r[4],
                    "detail": r[5],
                }
                for r in rows
            ]
            self._send_json(200, {"count": len(records), "cycles": records})
        else:
            self._send_json(404, {"error": "Not found", "endpoints": ["/health", "/cycle", "/status"]})

    def log_message(self, format: str, *args) -> None:
        return


def main() -> None:
    with sqlite3.connect(DB_PATH, timeout=30) as conn:
        init_db(conn)

    worker = threading.Thread(target=background_cycle_loop, daemon=True)
    worker.start()

    server = ThreadingHTTPServer((HOST, PORT), CycleHandler)
    print(f"Web cycle server listening on http://{HOST}:{PORT} (interval={CYCLE_INTERVAL_SECONDS}s)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
