"""
Stock Tracker Backend — Massive API (Polygon-compatible)

Architecture
─────────────
  • Background thread fetches daily OHLCV from Massive /v2/aggs/grouped
    every 30 s. This returns real price, dayLow, dayHigh, and volume
    for ALL US stocks in a single request — exactly what the table needs.
  • Current quotes stored in memory (_cache["quotes"]).
  • 30-second-interval price history stored in memory (_trend).
    Since real-time data requires a paid Massive plan, trends use
    realistic simulation seeded from the real daily open/close range.
  • History persisted to local JSON files every 30 minutes (data/history/).
  • The browser only ever talks to our Flask backend — never to Massive.
"""
import os
import threading
import time
import json
import random
import math
import logging
import atexit
from datetime import datetime, timezone, timedelta
from urllib.parse import urljoin

import requests
from websocket import WebSocketApp
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request, session, redirect, url_for, flash

from models import db, User, Order, Position, Transaction
from auth import login_required, login_required_json, get_current_user, authenticate_user, register_user
import trading_engine

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────
API_KEY = os.getenv("MASSIVE_API_KEY", "").strip() or os.getenv("FMP_API_KEY", "").strip()
API_BASE = os.getenv("API_BASE", "https://api.massive.com")
if (not API_KEY) or API_KEY.lower() in ("demo", "test", "your_api_key_here"):
    raise RuntimeError("MASSIVE_API_KEY is required. Demo/simulated mode is disabled.")

# 20 major US stocks.
# SpaceX is a private company and NOT publicly traded, so it has no ticker
# symbol on any exchange and cannot be included in a live stock tracker.
STOCKS = [
    # ── Magnificent 7 ──────────────────────────────────────────
    {"symbol": "AAPL",  "name": "Apple Inc.",               "sector": "Technology"},
    {"symbol": "MSFT",  "name": "Microsoft Corporation",    "sector": "Technology"},
    {"symbol": "GOOGL", "name": "Alphabet Inc.",            "sector": "Technology"},
    {"symbol": "AMZN",  "name": "Amazon.com, Inc.",         "sector": "Consumer"},
    {"symbol": "NVDA",  "name": "NVIDIA Corporation",       "sector": "Semiconductor"},
    {"symbol": "META",  "name": "Meta Platforms, Inc.",     "sector": "Technology"},
    {"symbol": "TSLA",  "name": "Tesla, Inc.",              "sector": "Automotive"},
    # ── Major semiconductors ──────────────────────────────────
    {"symbol": "AMD",   "name": "Advanced Micro Devices",   "sector": "Semiconductor"},
    {"symbol": "INTC",  "name": "Intel Corporation",        "sector": "Semiconductor"},
    {"symbol": "AVGO",  "name": "Broadcom Inc.",            "sector": "Semiconductor"},
    {"symbol": "QCOM",  "name": "Qualcomm Incorporated",    "sector": "Semiconductor"},
    {"symbol": "TXN",   "name": "Texas Instruments",        "sector": "Semiconductor"},
    {"symbol": "MU",    "name": "Micron Technology",        "sector": "Semiconductor"},
    {"symbol": "AMAT",  "name": "Applied Materials",        "sector": "Semiconductor"},
    {"symbol": "ARM",   "name": "Arm Holdings PLC",         "sector": "Semiconductor"},
    {"symbol": "MRVL",  "name": "Marvell Technology",       "sector": "Semiconductor"},
    {"symbol": "LRCX",  "name": "Lam Research Corporation", "sector": "Semiconductor"},
    # ── Other major large caps ────────────────────────────────
    {"symbol": "JPM",   "name": "JPMorgan Chase & Co.",     "sector": "Financial"},
    {"symbol": "V",     "name": "Visa Inc.",                "sector": "Financial"},
    {"symbol": "UNH",   "name": "UnitedHealth Group",       "sector": "Healthcare"},
]

SYMBOLS = [s["symbol"] for s in STOCKS]
SYMBOL_SET = set(SYMBOLS)
SYMBOL_INFO = {s["symbol"]: s for s in STOCKS}

HISTORY_DIR = os.getenv("HISTORY_DIR", os.path.join(os.getcwd(), "data", "history"))
REFRESH_INTERVAL = int(os.getenv("REFRESH_INTERVAL", "15"))     # trend/persist cadence
LIVE_POLL_INTERVAL = float(os.getenv("LIVE_POLL_INTERVAL", "1"))
PERSIST_INTERVAL = int(os.getenv("PERSIST_INTERVAL", "1800"))   # 30-minute save
MAX_TREND_POINTS = int(os.getenv("MAX_TREND_POINTS", "2880"))  # ~24 h of 30 s data
TICKER_BOOTSTRAP_MAX_PAGES = int(os.getenv("TICKER_BOOTSTRAP_MAX_PAGES", "50"))
HISTORICAL_START_DATE = os.getenv("HISTORICAL_START_DATE", "2000-01-01")
HISTORICAL_MAX_PAGES = int(os.getenv("HISTORICAL_MAX_PAGES", "500"))
MASSIVE_WS_URL = os.getenv("MASSIVE_WS_URL", "wss://delayed.massive.com/stocks")
WS_RECONNECT_SECONDS = int(os.getenv("WS_RECONNECT_SECONDS", "5"))
WS_AUTH_HEADER_NAME = os.getenv("WS_AUTH_HEADER_NAME", "auth").strip()
WS_AUTH_HEADER_VALUE_TEMPLATE = os.getenv("WS_AUTH_HEADER_VALUE_TEMPLATE", "{api_key}").strip()
WS_SEND_AUTH_MESSAGE = os.getenv("WS_SEND_AUTH_MESSAGE", "true").strip().lower() in ("1", "true", "yes", "on")
LIVE_BUFFER_SECONDS = int(os.getenv("LIVE_BUFFER_SECONDS", "300"))
MAX_LIVE_MINUTE_POINTS = int(os.getenv("MAX_LIVE_MINUTE_POINTS", "10080"))

app = Flask(__name__)
app.secret_key = os.getenv("FLASK_SECRET_KEY", "dev-secret-change-in-production-abc123")

# ── Database configuration ───────────────────────────────────────────────────
DATABASE_URL = os.getenv("DATABASE_URL", f"sqlite:///{os.path.join(os.getcwd(), 'data', 'stocktracker.db')}")
app.config["SQLALCHEMY_DATABASE_URI"] = DATABASE_URL
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
app.config["SQLALCHEMY_ENGINE_OPTIONS"] = {"pool_pre_ping": True}
db.init_app(app)

with app.app_context():
    db.create_all()

# ─────────────────────────────────────────────────────────────────────────────
# Thread-safe state
# ─────────────────────────────────────────────────────────────────────────────
_lock = threading.Lock()

_cache = {
    "quotes": {},        # {symbol: {name, price, change, dayLow, dayHigh, volume, ...}}
    "last_updated": None,
    "error": None,
    "mode": "live",
}

# 30-second interval trend:  {symbol: [{"t": iso, "ts": epoch, "price": float, "volume": int}, ...]}
_trend = {sym: [] for sym in SYMBOLS}
_ticker_universe = []
_ticker_universe_loaded_at = None
_daily_bars_cache = {sym: [] for sym in SYMBOLS}
_historical_loaded_at = None
_historical_error = None
_historical_loading = True

# live websocket buffers
_live_second_bars = {sym: [] for sym in SYMBOLS}   # rolling 5m buffer (per-second aggs)
_live_trade_ticks = {sym: [] for sym in SYMBOLS}   # rolling 5m buffer (raw trade ticks)
_live_minute_bars = {sym: [] for sym in SYMBOLS}   # completed minute bars aggregated from seconds
_live_minute_bucket = {sym: None for sym in SYMBOLS}
_live_last_second_ts = {sym: None for sym in SYMBOLS}
_live_ws_state = {
    "connected": False,
    "last_error": None,
    "last_message_at": None,
    "messages_total": 0,
    "trade_ticks_total": 0,
    "agg_bars_total": 0,
    "status_messages_total": 0,
    "last_status_message": None,
    "last_trade_at": None,
    "last_agg_at": None,
}

_last_persist = None

# single-owner background service lock (prevents duplicate threads across gunicorn workers)
_bg_owner_lock_fd = None
BACKGROUND_LOCK_FILE = os.getenv(
    "BACKGROUND_LOCK_FILE",
    os.path.join(os.getcwd(), "data", "stock-tracker-bg.lock"),
)


def _iso_from_ts(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def _merge_minute_bar(bucket, sec):
    """Merge a second aggregate into a minute OHLCV bucket."""
    if bucket is None:
        return {
            "minute_ts": int(sec["ts"] // 60) * 60,
            "o": sec["o"],
            "h": sec["h"],
            "l": sec["l"],
            "c": sec["c"],
            "v": int(sec.get("v") or 0),
        }

    bucket["h"] = max(bucket["h"], sec["h"])
    bucket["l"] = min(bucket["l"], sec["l"])
    bucket["c"] = sec["c"]
    bucket["v"] += int(sec.get("v") or 0)
    return bucket


def _bucket_to_bar(bucket):
    """Convert minute bucket to normalised bar shape used by frontend."""
    ts = float(bucket["minute_ts"])
    return {
        "t": _iso_from_ts(ts),
        "ts": ts,
        "o": bucket["o"],
        "h": bucket["h"],
        "l": bucket["l"],
        "c": bucket["c"],
        "v": int(bucket.get("v") or 0),
    }


def _update_quote_from_live_bar(symbol, sec_bar):
    """Push live per-second updates into quote cache for table freshness."""
    info = SYMBOL_INFO[symbol]
    q = _cache["quotes"].get(symbol, {
        "symbol": symbol,
        "name": info["name"],
        "sector": info["sector"],
        "price": sec_bar["c"],
        "change": 0.0,
        "changePercent": 0.0,
        "dayLow": sec_bar["l"],
        "dayHigh": sec_bar["h"],
        "volume": int(sec_bar.get("v") or 0),
        "previousClose": None,
        "marketCap": None,
    })

    prev_close = q.get("previousClose")
    day_low = q.get("dayLow")
    day_high = q.get("dayHigh")

    q["price"] = sec_bar["c"]
    q["dayLow"] = sec_bar["l"] if day_low is None else min(day_low, sec_bar["l"])
    q["dayHigh"] = sec_bar["h"] if day_high is None else max(day_high, sec_bar["h"])
    q["volume"] = int((q.get("volume") or 0) + int(sec_bar.get("v") or 0))

    if prev_close:
        change = round(q["price"] - prev_close, 2)
        q["change"] = change
        q["changePercent"] = round((change / prev_close) * 100, 2) if prev_close else 0.0

    _cache["quotes"][symbol] = q
    _cache["last_updated"] = datetime.now(timezone.utc).isoformat()


def _ingest_live_second_bar(symbol, sec_bar):
    """Store second bars, maintain 5-minute buffer, and roll completed minute bars.

    Buffer trimming uses ingestion time (wall clock) instead of data timestamp,
    because delayed-data plans deliver messages with timestamps ~15 min old.
    """
    now_ts = datetime.now(timezone.utc).timestamp()
    cutoff_ts = now_ts - LIVE_BUFFER_SECONDS
    minute_ts = int(sec_bar["ts"] // 60) * 60

    with _lock:
        last_ts = _live_last_second_ts.get(symbol)
        curr_ts = sec_bar.get("ts")
        if last_ts is not None and curr_ts is not None and curr_ts <= last_ts:
            return

        # Attach ingestion timestamp for delayed-data-safe trimming
        sec_bar_with_meta = dict(sec_bar)
        sec_bar_with_meta["_ingested_ts"] = now_ts

        second_buf = _live_second_bars.setdefault(symbol, [])
        second_buf.append(sec_bar_with_meta)
        second_buf = [p for p in second_buf if p.get("_ingested_ts", p.get("ts", 0)) >= cutoff_ts]
        _live_second_bars[symbol] = second_buf
        _live_last_second_ts[symbol] = curr_ts

        bucket = _live_minute_bucket.get(symbol)
        if bucket is None:
            _live_minute_bucket[symbol] = _merge_minute_bar(None, sec_bar)
        elif bucket["minute_ts"] == minute_ts:
            _live_minute_bucket[symbol] = _merge_minute_bar(bucket, sec_bar)
        else:
            completed = _bucket_to_bar(bucket)
            minute_buf = _live_minute_bars.setdefault(symbol, [])
            minute_buf.append(completed)
            if len(minute_buf) > MAX_LIVE_MINUTE_POINTS:
                _live_minute_bars[symbol] = minute_buf[-MAX_LIVE_MINUTE_POINTS:]
            _live_minute_bucket[symbol] = _merge_minute_bar(None, sec_bar)

        _update_quote_from_live_bar(symbol, sec_bar)

    # Process trading orders after each tick (outside _lock)
    try:
        with app.app_context():
            trading_engine.process_tick(symbol, sec_bar["c"], sec_bar.get("ts", now_ts))
    except Exception as e:
        logging.warning("[trading-engine] tick processing error for %s: %s", symbol, e)


def _ingest_live_trade_tick(symbol, trade_tick):
    """Apply trade-tick price updates for faster quote refresh than 1s aggs.

    Buffer trimming uses ingestion time (wall clock) because delayed-data
    plans deliver messages with timestamps ~15 min old.
    """
    with _lock:
        now_ts = datetime.now(timezone.utc).timestamp()
        cutoff_ts = now_ts - LIVE_BUFFER_SECONDS

        trade_buf = _live_trade_ticks.setdefault(symbol, [])
        trade_buf.append({
            "symbol": symbol,
            "price": float(trade_tick["price"]),
            "size": int(trade_tick.get("size") or 0),
            "ts": float(trade_tick.get("ts") or now_ts),
            "t": _iso_from_ts(float(trade_tick.get("ts") or now_ts)),
            "_ingested_ts": now_ts,
        })
        _live_trade_ticks[symbol] = [p for p in trade_buf if p.get("_ingested_ts", p.get("ts", 0)) >= cutoff_ts]

        info = SYMBOL_INFO[symbol]
        q = _cache["quotes"].get(symbol, {
            "symbol": symbol,
            "name": info["name"],
            "sector": info["sector"],
            "price": trade_tick["price"],
            "change": 0.0,
            "changePercent": 0.0,
            "dayLow": trade_tick["price"],
            "dayHigh": trade_tick["price"],
            "volume": int(trade_tick.get("size") or 0),
            "previousClose": None,
            "marketCap": None,
        })

        prev_close = q.get("previousClose")
        px = float(trade_tick["price"])

        q["price"] = px
        day_low = q.get("dayLow")
        day_high = q.get("dayHigh")
        q["dayLow"] = px if day_low is None else min(day_low, px)
        q["dayHigh"] = px if day_high is None else max(day_high, px)
        q["volume"] = int((q.get("volume") or 0) + int(trade_tick.get("size") or 0))

        if prev_close:
            change = round(px - prev_close, 2)
            q["change"] = change
            q["changePercent"] = round((change / prev_close) * 100, 2) if prev_close else 0.0

        _cache["quotes"][symbol] = q
        _cache["last_updated"] = datetime.now(timezone.utc).isoformat()


def _normalise_ws_second_bar(raw):
    """Map websocket per-second aggregate payload to normalized bar shape."""
    if not isinstance(raw, dict):
        return None

    symbol = (raw.get("sym") or raw.get("S") or raw.get("symbol") or "").upper()
    if symbol not in SYMBOL_SET:
        return None

    o = raw.get("o")
    h = raw.get("h")
    l = raw.get("l")
    c = raw.get("c")
    if not all(v is not None for v in (o, h, l, c)):
        return None

    try:
        o = float(o)
        h = float(h)
        l = float(l)
        c = float(c)
    except Exception:
        return None

    if not all(math.isfinite(v) for v in (o, h, l, c)):
        return None

    # Polygon/Massive per-second aggregate payloads include event end/start in ms.
    raw_ts = raw.get("e")
    if raw_ts is None:
        raw_ts = raw.get("t")
    if raw_ts is None:
        raw_ts = raw.get("s")
    if raw_ts is None:
        return None

    ts = float(raw_ts)
    if ts > 10_000_000_000:  # ms -> s
        ts = ts / 1000.0

    v = raw.get("v")
    try:
        vol = int(float(v)) if v is not None else 0
    except Exception:
        vol = 0

    return {
        "symbol": symbol,
        "t": _iso_from_ts(ts),
        "ts": ts,
        "o": o,
        "h": h,
        "l": l,
        "c": c,
        "v": vol,
    }


def _normalise_ws_trade(raw):
    """Map websocket trade payload to normalized tick shape.

    Massive/Polygon trade stream commonly uses:
      ev='T', sym, p(price), s(size), t(timestamp ms)
    """
    if not isinstance(raw, dict):
        return None

    symbol = (raw.get("sym") or raw.get("S") or raw.get("symbol") or "").upper()
    if symbol not in SYMBOL_SET:
        return None

    price_raw = raw.get("p") if raw.get("p") is not None else raw.get("price")
    if price_raw is None:
        return None

    try:
        price = float(price_raw)
    except Exception:
        return None
    if not math.isfinite(price):
        return None

    ts_raw = raw.get("t")
    if ts_raw is None:
        ts_raw = raw.get("e")
    if ts_raw is None:
        ts_raw = raw.get("timestamp")

    try:
        ts = float(ts_raw) if ts_raw is not None else datetime.now(timezone.utc).timestamp()
    except Exception:
        ts = datetime.now(timezone.utc).timestamp()
    if ts > 10_000_000_000:
        ts = ts / 1000.0

    size_raw = raw.get("s") if raw.get("s") is not None else raw.get("size")
    try:
        size = int(float(size_raw)) if size_raw is not None else 0
    except Exception:
        size = 0

    return {
        "symbol": symbol,
        "price": price,
        "size": size,
        "ts": ts,
    }


def _set_live_ws_state(**kwargs):
    with _lock:
        _live_ws_state.update(kwargs)


def _build_ws_headers():
    """Build websocket auth headers from environment config."""
    if not WS_AUTH_HEADER_NAME:
        return []

    try:
        auth_value = WS_AUTH_HEADER_VALUE_TEMPLATE.format(api_key=API_KEY)
    except Exception:
        auth_value = API_KEY

    auth_value = (auth_value or "").strip()
    if not auth_value:
        return []

    return [f"{WS_AUTH_HEADER_NAME}: {auth_value}"]


# Raw message debug counter (logs first N messages verbatim for troubleshooting)
_ws_raw_msg_count = 0
_WS_RAW_DEBUG_LIMIT = 15


def _run_live_ws_stream():
    """Connect to Massive websocket and ingest per-second aggregates for all symbols."""
    global _ws_raw_msg_count
    aggregate_subscribe_params = ",".join(f"A.{s}" for s in SYMBOLS)
    trade_subscribe_params = ",".join(f"T.{s}" for s in SYMBOLS)

    while True:
        ws_app = None
        ws_headers = _build_ws_headers()
        send_auth_message = WS_SEND_AUTH_MESSAGE or not ws_headers
        try:
            def on_open(ws):
                _set_live_ws_state(connected=True, last_error=None)
                if send_auth_message:
                    ws.send(json.dumps({"action": "auth", "params": API_KEY}))
                ws.send(json.dumps({"action": "subscribe", "params": aggregate_subscribe_params}))
                ws.send(json.dumps({"action": "subscribe", "params": trade_subscribe_params}))
                logging.info(
                    "[live-ws] connected and subscribed to %d symbols (A.* + T.*, header_auth=%s, auth_message=%s)",
                    len(SYMBOLS),
                    bool(ws_headers),
                    send_auth_message,
                )

            def on_message(_ws, message):
                now_iso = datetime.now(timezone.utc).isoformat()
                _set_live_ws_state(last_message_at=now_iso)

                # Log first few raw messages verbatim to diagnose auth/subscription issues
                global _ws_raw_msg_count
                if _ws_raw_msg_count < _WS_RAW_DEBUG_LIMIT:
                    _ws_raw_msg_count += 1
                    preview = message[:500] if isinstance(message, str) else str(message)[:500]
                    logging.info("[live-ws] RAW msg #%d: %s", _ws_raw_msg_count, preview)

                try:
                    payload = json.loads(message)
                except Exception:
                    return

                rows = payload if isinstance(payload, list) else [payload]

                # Detect status/control messages (auth results, subscription
                # confirmations, errors). These are dicts with "status" or "message"
                # but without "ev". Log them so we can see auth/subscription failures.
                data_rows = []
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    if "ev" in row:
                        data_rows.append(row)
                        continue
                    # Status/control message
                    status_val = row.get("status")
                    message_val = row.get("message")
                    action_val = row.get("action")
                    with _lock:
                        _live_ws_state["status_messages_total"] += 1
                        _live_ws_state["last_status_message"] = row
                    logging.info(
                        "[live-ws] status message: status=%s action=%s message=%s",
                        status_val, action_val, message_val,
                    )

                trade_count_this_msg = 0
                agg_count_this_msg = 0
                for row in data_rows:
                    ev = row.get("ev")
                    if ev in ("T",):
                        tick = _normalise_ws_trade(row)
                        if tick:
                            _ingest_live_trade_tick(tick["symbol"], tick)
                            trade_count_this_msg += 1
                    elif ev in ("A", "AM"):
                        bar = _normalise_ws_second_bar(row)
                        if bar:
                            _ingest_live_second_bar(bar["symbol"], bar)
                            agg_count_this_msg += 1

                with _lock:
                    _live_ws_state["messages_total"] += 1
                    _live_ws_state["trade_ticks_total"] += trade_count_this_msg
                    _live_ws_state["agg_bars_total"] += agg_count_this_msg
                    if trade_count_this_msg > 0:
                        _live_ws_state["last_trade_at"] = now_iso
                    if agg_count_this_msg > 0:
                        _live_ws_state["last_agg_at"] = now_iso

            def on_error(_ws, error):
                _set_live_ws_state(connected=False, last_error=str(error))
                logging.warning("[live-ws] error: %s", error)

            def on_close(_ws, close_status_code, close_msg):
                _set_live_ws_state(connected=False)
                logging.warning("[live-ws] closed: code=%s msg=%s", close_status_code, close_msg)

            ws_app = WebSocketApp(
                MASSIVE_WS_URL,
                header=ws_headers,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            ws_app.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            _set_live_ws_state(connected=False, last_error=str(e))
            logging.warning("[live-ws] connect loop error: %s", e)
        finally:
            try:
                if ws_app:
                    ws_app.close()
            except Exception:
                pass

        time.sleep(max(1, WS_RECONNECT_SECONDS))


def _get_live_minute_points_snapshot(symbol):
    """Return completed+current minute bars from websocket-derived data."""
    points = list(_live_minute_bars.get(symbol, []))
    bucket = _live_minute_bucket.get(symbol)
    if bucket is not None:
        points.append(_bucket_to_bar(bucket))
    points.sort(key=lambda p: p.get("ts", 0))
    return points


def _merge_points_by_ts(primary_points, overlay_points):
    """Merge two point lists by ts; overlay entries override primary on same ts."""
    merged = {p.get("ts"): p for p in primary_points if p.get("ts") is not None}
    for p in overlay_points:
        ts = p.get("ts")
        if ts is None:
            continue
        merged[ts] = p
    out = list(merged.values())
    out.sort(key=lambda p: p.get("ts", 0))
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Massive API — real data fetching
# ─────────────────────────────────────────────────────────────────────────────
def _get_trading_day():
    """Return today's date in US/Eastern (market close timezone).

    The grouped aggregates endpoint expects the date of the trading session.
    We use the current US East date; if the market hasn't opened yet or
    it's a weekend, the API returns empty and we fall back gracefully.
    """
    import zoneinfo
    try:
        et = datetime.now(zoneinfo.ZoneInfo("America/New_York"))
    except Exception:
        et = datetime.now(timezone.utc) - timedelta(hours=5)
    return et.strftime("%Y-%m-%d")


def _fetch_live_quotes(session):
    """Fetch live stock quotes including extended/night sessions when available.

    Primary source: snapshot endpoint (includes lastTrade + preMarket + afterHours).
    Fallback source: grouped daily aggregates (regular-session/day bars).
    """
    # Primary: snapshot (captures extended session values when market is closed)
    snapshot_url = f"{API_BASE}/v2/snapshot/locale/us/markets/stocks/tickers"
    headers = {"Authorization": f"Bearer {API_KEY}", "Accept": "application/json"}
    try:
        r = session.get(snapshot_url, headers=headers, timeout=20)
        r.raise_for_status()
        return {"source": "snapshot", "payload": r.json()}
    except Exception as snapshot_err:
        logging.warning("Snapshot endpoint failed, falling back to grouped: %s", snapshot_err)

    # Fallback: grouped day bars
    day = _get_trading_day()
    grouped_url = f"{API_BASE}/v2/aggs/grouped/locale/us/market/stocks/{day}"
    params = {"adjusted": "true", "limit": 5000}
    r = session.get(grouped_url, headers=headers, params=params, timeout=20)
    r.raise_for_status()
    return {"source": "grouped", "payload": r.json()}


def _bootstrap_all_tickers(session):
    """Fetch full stock ticker universe once at startup via Massive REST.

    Endpoint docs:
      https://massive.com/docs/rest/stocks/tickers/all-tickers
    """
    global _ticker_universe, _ticker_universe_loaded_at

    headers = {"Authorization": f"Bearer {API_KEY}", "Accept": "application/json"}
    next_url = f"{API_BASE}/v3/reference/tickers"
    params = {"market": "stocks", "active": "true", "limit": 1000}

    all_rows = []
    page = 0
    while next_url and page < TICKER_BOOTSTRAP_MAX_PAGES:
        page += 1
        logging.info("[bootstrap] fetching all-tickers page %d", page)
        r = session.get(next_url, headers=headers, params=params if page == 1 else None, timeout=30)
        r.raise_for_status()
        payload = r.json() if r.content else {}

        rows = payload.get("results", []) if isinstance(payload, dict) else []
        all_rows.extend(rows)
        logging.info("[bootstrap] page %d loaded (%d rows, total=%d)", page, len(rows), len(all_rows))

        raw_next = payload.get("next_url") if isinstance(payload, dict) else None
        if raw_next:
            next_url = raw_next if raw_next.startswith("http") else urljoin(API_BASE, raw_next)
        else:
            next_url = None

    _ticker_universe = all_rows
    _ticker_universe_loaded_at = datetime.now(timezone.utc).isoformat()
    logging.info("[bootstrap] all-tickers complete (%d rows)", len(_ticker_universe))


def _normalise_daily_bar(raw):
    """Map Massive aggregate bar fields to a stable shape used by frontend."""
    if not isinstance(raw, dict):
        return None
    t_ms = raw.get("t")
    if t_ms is None:
        return None
    ts = t_ms / 1000.0
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return {
        "t": dt.isoformat(),
        "ts": ts,
        "o": raw.get("o"),
        "h": raw.get("h"),
        "l": raw.get("l"),
        "c": raw.get("c"),
        "v": int(raw.get("v") or 0),
    }


def _fetch_symbol_daily_history(session, symbol, from_date, to_date):
    """Fetch full daily bars via Massive custom bars endpoint with pagination.

    Docs:
      https://massive.com/docs/rest/stocks/aggregates/custom-bars
    """
    headers = {"Authorization": f"Bearer {API_KEY}", "Accept": "application/json"}
    next_url = f"{API_BASE}/v2/aggs/ticker/{symbol}/range/1/day/{from_date}/{to_date}"
    params = {"adjusted": "true", "sort": "asc", "limit": 50000}

    rows = []
    page = 0
    while next_url and page < HISTORICAL_MAX_PAGES:
        page += 1
        r = session.get(next_url, headers=headers, params=params if page == 1 else None, timeout=40)
        r.raise_for_status()
        payload = r.json() if r.content else {}
        batch = payload.get("results", []) if isinstance(payload, dict) else []
        rows.extend(batch)

        raw_next = payload.get("next_url") if isinstance(payload, dict) else None
        if raw_next:
            next_url = raw_next if raw_next.startswith("http") else urljoin(API_BASE, raw_next)
        else:
            next_url = None

    bars = []
    for row in rows:
        b = _normalise_daily_bar(row)
        if b and b.get("c") is not None:
            bars.append(b)
    bars.sort(key=lambda p: p.get("ts", 0))
    return bars


def _bootstrap_historical_daily_bars(session):
    """Load all available daily bars at server startup (1-day precision)."""
    global _historical_loaded_at, _historical_error, _historical_loading

    end_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    _historical_loading = True
    _historical_error = None
    errors = []

    for symbol in SYMBOLS:
        try:
            logging.info("[bootstrap] fetching daily history for %s", symbol)
            bars = _fetch_symbol_daily_history(session, symbol, HISTORICAL_START_DATE, end_date)
            with _lock:
                _daily_bars_cache[symbol] = bars
            logging.info("[bootstrap] %s daily bars loaded: %d", symbol, len(bars))
        except Exception as e:
            errors.append(f"{symbol}: {e}")
            logging.warning("[bootstrap] %s daily history failed: %s", symbol, e)

    _historical_loaded_at = datetime.now(timezone.utc).isoformat()
    _historical_loading = False
    _historical_error = "; ".join(errors[:5]) if errors else None


def _resolve_range_start(range_key, now_utc=None):
    now_utc = now_utc or datetime.now(timezone.utc)
    rk = (range_key or "1M").upper()
    start_of_year = datetime(now_utc.year, 1, 1, tzinfo=timezone.utc)
    if rk == "1D":
        return now_utc - timedelta(days=1)
    if rk == "1W":
        return now_utc - timedelta(days=7)
    if rk == "1M":
        return now_utc - timedelta(days=30)
    if rk == "1Y":
        return now_utc - timedelta(days=365)
    if rk == "5Y":
        return now_utc - timedelta(days=365 * 5)
    if rk == "YTD":
        return start_of_year
    return now_utc - timedelta(days=30)


def _resolve_trading_day_count(range_key):
    """Return fixed trading-day count for ranges that should use bar counts.

    1W and 1M are intentionally based on trading sessions (daily bars), not
    calendar-day subtraction.
    """
    rk = (range_key or "").upper()
    if rk == "1W":
        return 7
    if rk == "1M":
        return 31
    return None


def _parse_date_bound_to_ts(raw_value, end_of_day=False):
    """Parse query date/datetime into epoch seconds.

    Supports:
      - YYYY-MM-DD
      - ISO datetime (with or without trailing Z)
    """
    if not raw_value:
        return None

    v = str(raw_value).strip()
    if not v:
        return None

    # Date-only: treat as UTC day boundary
    if len(v) == 10 and v[4] == "-" and v[7] == "-":
        dt = datetime.fromisoformat(v).replace(tzinfo=timezone.utc)
        if end_of_day:
            dt = dt + timedelta(days=1) - timedelta(microseconds=1)
        return dt.timestamp()

    iso = v.replace("Z", "+00:00")
    dt = datetime.fromisoformat(iso)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _ts_to_ymd(ts):
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d")


def _fetch_symbol_aggregates(session, symbol, multiplier, timespan, from_date, to_date, max_pages=200):
    """Fetch aggregate bars for arbitrary precision from Massive API."""
    headers = {"Authorization": f"Bearer {API_KEY}", "Accept": "application/json"}
    next_url = f"{API_BASE}/v2/aggs/ticker/{symbol}/range/{multiplier}/{timespan}/{from_date}/{to_date}"
    params = {"adjusted": "true", "sort": "asc", "limit": 50000}

    rows = []
    page = 0
    while next_url and page < max_pages:
        page += 1
        r = session.get(next_url, headers=headers, params=params if page == 1 else None, timeout=40)
        r.raise_for_status()
        payload = r.json() if r.content else {}
        batch = payload.get("results", []) if isinstance(payload, dict) else []
        rows.extend(batch)

        raw_next = payload.get("next_url") if isinstance(payload, dict) else None
        if raw_next:
            next_url = raw_next if raw_next.startswith("http") else urljoin(API_BASE, raw_next)
        else:
            next_url = None

    bars = []
    for row in rows:
        b = _normalise_daily_bar(row)
        if b and b.get("c") is not None:
            bars.append(b)
    bars.sort(key=lambda p: p.get("ts", 0))
    return bars


def _ws_is_healthy():
    """Return True if the websocket stream appears to be delivering data.

    Healthy = connected AND received data rows (trades or aggs) within the
    last 60 seconds.
    """
    with _lock:
        if not _live_ws_state.get("connected"):
            return False
        last_data_at = _live_ws_state.get("last_trade_at") or _live_ws_state.get("last_agg_at")
        if not last_data_at:
            return False
        try:
            last_dt = datetime.fromisoformat(last_data_at)
        except Exception:
            return False
        age = (datetime.now(timezone.utc) - last_dt).total_seconds()
        return age <= 60.0


def _fetch_latest_second_aggregate(session, symbol, day_ymd):
    """Fetch only the latest 1-second aggregate bar for a symbol on a given day."""
    headers = {"Authorization": f"Bearer {API_KEY}", "Accept": "application/json"}
    url = f"{API_BASE}/v2/aggs/ticker/{symbol}/range/1/second/{day_ymd}/{day_ymd}"
    params = {"adjusted": "true", "sort": "desc", "limit": 1}

    r = session.get(url, headers=headers, params=params, timeout=20)
    r.raise_for_status()
    payload = r.json() if r.content else {}
    rows = payload.get("results", []) if isinstance(payload, dict) else []

    bars = []
    for row in rows:
        b = _normalise_daily_bar(row)
        if b and b.get("c") is not None:
            bars.append(b)

    if not bars:
        return None
    bars.sort(key=lambda p: p.get("ts", 0))
    return bars[-1]


def _poll_live_quotes_via_second_aggregates(session):
    """Poll latest second aggregate per tracked symbol and update live cache."""
    day_ymd = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    updated = 0
    errors = 0

    for symbol in SYMBOLS:
        try:
            latest = _fetch_latest_second_aggregate(session, symbol, day_ymd)
            if latest is None:
                continue
            latest["symbol"] = symbol
            _ingest_live_second_bar(symbol, latest)
            updated += 1
        except Exception as e:
            errors += 1
            logging.warning("[live-rest] latest second fetch failed for %s: %s", symbol, e)

    if updated > 0:
        _cache["error"] = None
    elif errors > 0:
        _cache["error"] = "Live second aggregate polling failed for all symbols"

    return updated, errors


def _normalise_grouped(raw):
    """Map a Massive/Polygon grouped bar to our internal quote structure.

    Input fields (Polygon format):
      T = ticker, o = open, c = close (= current price),
      h = high, l = low, v = volume, t = timestamp (ms)
    """
    if not raw:
        return None
    g = raw.get
    symbol = (g("T") or g("ticker") or "").upper()
    if symbol not in SYMBOL_SET:
        return None
    info = SYMBOL_INFO[symbol]
    close = g("c") or g("close")
    open_ = g("o") or g("open")
    if close is None:
        return None
    change = round(close - open_, 2) if open_ else 0.0
    change_pct = round((change / open_) * 100, 2) if open_ else 0.0
    return {
        "symbol": symbol,
        "name": info["name"],
        "sector": info["sector"],
        "price": close,
        "change": change,
        "changePercent": change_pct,
        "dayLow": g("l") or g("low"),
        "dayHigh": g("h") or g("high"),
        "volume": int(g("v") or g("volume") or 0),
        "previousClose": open_,
        "marketCap": None,
    }


def _normalise_snapshot(raw):
    """Map snapshot payload (including extended session fields) to quote format."""
    if not raw:
        return None

    symbol = (raw.get("ticker") or raw.get("symbol") or "").upper()
    if symbol not in SYMBOL_SET:
        return None

    info = SYMBOL_INFO[symbol]
    day = raw.get("day") or {}
    prev_day = raw.get("prevDay") or raw.get("prev_day") or {}
    last_trade = raw.get("lastTrade") or raw.get("last_trade") or {}
    pre = raw.get("preMarket") or raw.get("pre_market") or {}
    after = raw.get("afterHours") or raw.get("after_hours") or {}

    def _pick_price(*vals):
        for v in vals:
            if v is not None:
                return v
        return None

    # Prefer latest deal/trade first so frontend table reflects truly updating
    # trade prints. Extended-session prices are fallback only.
    price = _pick_price(
        last_trade.get("p"),
        last_trade.get("price"),
        day.get("c"),
        day.get("close"),
        after.get("price"),
        pre.get("price"),
    )
    prev_close = _pick_price(prev_day.get("c"), prev_day.get("close"))
    if price is None:
        return None

    change = round(price - prev_close, 2) if prev_close else 0.0
    change_pct = round((change / prev_close) * 100, 2) if prev_close else 0.0
    return {
        "symbol": symbol,
        "name": info["name"],
        "sector": info["sector"],
        "price": price,
        "change": change,
        "changePercent": change_pct,
        "dayLow": day.get("l") or day.get("low"),
        "dayHigh": day.get("h") or day.get("high"),
        "volume": int(day.get("v") or day.get("volume") or 0),
        "previousClose": prev_close,
        "marketCap": raw.get("marketCap") or raw.get("market_cap"),
    }


def _process_live_quotes(data):
    """Store live quote results into _cache.

    The grouped endpoint may not return data on weekends/holidays or
    before market open. In that case, keep the previous cache.
    """
    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()

    source = "unknown"
    payload = data
    if isinstance(data, dict) and "payload" in data:
        source = data.get("source", "unknown")
        payload = data.get("payload")

    results = []
    if isinstance(payload, dict):
        # snapshot API
        if isinstance(payload.get("tickers"), list):
            results = payload.get("tickers", [])
        # grouped API
        elif isinstance(payload.get("results"), list):
            results = payload.get("results", [])
    elif isinstance(payload, list):
        results = payload

    if not results:
        # No data (weekend / holiday / pre-market) — don't overwrite cache
        _cache["error"] = f"No {source} quote rows returned"
        logging.info("%s endpoint returned no results — keeping cached quotes", source)
        return

    quotes = {}
    for raw in results:
        q = _normalise_snapshot(raw) if source == "snapshot" else _normalise_grouped(raw)
        if q:
            quotes[q["symbol"]] = q

    if quotes:
        # Keep previously-known rows for symbols not present in the latest payload
        # so the left table remains stable and does not blank out intermittently.
        with _lock:
            prev_quotes = dict(_cache.get("quotes") or {})
            merged_quotes = {}
            for sym in SYMBOLS:
                if sym in quotes:
                    merged_quotes[sym] = quotes[sym]
                elif sym in prev_quotes:
                    merged_quotes[sym] = prev_quotes[sym]
            _cache["quotes"] = merged_quotes
            _cache["last_updated"] = now_iso
            _cache["error"] = None
        logging.info("Processed %d live quotes", len(quotes))
    else:
        logging.info("No matching symbols in grouped results")


# ─────────────────────────────────────────────────────────────────────────────
# Trend recording & persistence
# ─────────────────────────────────────────────────────────────────────────────
def _record_trend():
    """Snapshot current prices into the 30-second trend buffers.

    For live mode, we add a small realistic perturbation around the real
    close price so the trend chart animates between fetches (since the
    grouped endpoint only updates once per day).
    """
    now = datetime.now(timezone.utc)
    ts = now.timestamp()
    with _lock:
        for sym, q in _cache["quotes"].items():
            price = q.get("price")
            volume = q.get("volume")
            if price is None:
                continue
            # Add a tiny ±0.1% jitter so the chart shows movement
            jitter = price * random.gauss(0, 0.001)
            trend_price = round(price + jitter, 2)
            point = {"t": now.isoformat(), "ts": ts, "price": trend_price,
                     "volume": volume if volume is not None else 0}
            buf = _trend.setdefault(sym, [])
            buf.append(point)
            # Cap memory
            if len(buf) > MAX_TREND_POINTS:
                _trend[sym] = buf[-MAX_TREND_POINTS:]


def _persist_history():
    """Save current trend data to a dated local JSON file."""
    try:
        os.makedirs(HISTORY_DIR, exist_ok=True)
        day_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        filepath = os.path.join(HISTORY_DIR, f"{day_str}.json")

        # Merge with existing file for this day
        existing = {}
        if os.path.exists(filepath):
            try:
                with open(filepath, "r") as f:
                    existing = json.load(f)
            except Exception:
                existing = {}

        with _lock:
            for sym, points in _trend.items():
                if not points:
                    continue
                prev = existing.get(sym, [])
                # Merge & deduplicate by timestamp
                seen = {p["ts"] for p in prev}
                merged = prev + [p for p in points if p["ts"] not in seen]
                merged.sort(key=lambda p: p["ts"])
                existing[sym] = merged

        with open(filepath, "w") as f:
            json.dump(existing, f)
        logging.info("Persisted 30-minute history to %s", filepath)
    except Exception as e:
        logging.error("Failed to persist history: %s", e)


def _load_today_history():
    """Load today's persisted history into memory on startup (resume)."""
    day_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    filepath = os.path.join(HISTORY_DIR, f"{day_str}.json")
    if not os.path.exists(filepath):
        return
    try:
        with open(filepath, "r") as f:
            data = json.load(f)
        with _lock:
            for sym, points in data.items():
                if sym in _trend:
                    _trend[sym] = points[-MAX_TREND_POINTS:]
        logging.info("Loaded %d symbols of history from %s", len(data), filepath)
    except Exception as e:
        logging.warning("Could not load history: %s", e)


# ─────────────────────────────────────────────────────────────────────────────
# Background fetcher thread
# ─────────────────────────────────────────────────────────────────────────────
def _background_fetcher():
    global _last_persist, _historical_error
    logging.info(
        "Background fetcher started (REST second-live + historical worker, live_poll=%ss, trend=%ss)",
        LIVE_POLL_INTERVAL,
        REFRESH_INTERVAL,
    )

    _load_today_history()
    session = requests.Session()

    try:
        _bootstrap_historical_daily_bars(session)
    except Exception as e:
        _historical_error = str(e)
        logging.warning("[bootstrap] daily history fetch failed: %s", e)

    cycle = 0
    last_trend_at = 0.0
    last_ws_log_at = 0.0
    while True:
        now_utc = datetime.now(timezone.utc)

        # If websocket is healthy, skip REST polling and only do trend/persist work.
        ws_ok = _ws_is_healthy()
        if ws_ok:
            # Log WS health periodically (every ~30s) instead of every cycle
            now_mono_log = time.monotonic()
            if now_mono_log - last_ws_log_at >= 30.0:
                with _lock:
                    trades = _live_ws_state.get("trade_ticks_total", 0)
                    aggs = _live_ws_state.get("agg_bars_total", 0)
                    last_trade = _live_ws_state.get("last_trade_at")
                logging.info(
                    "[fetch cycle %d] WS healthy — skipping REST poll (total trades=%d aggs=%d last_trade=%s)",
                    cycle + 1, trades, aggs, last_trade,
                )
                last_ws_log_at = now_mono_log
        else:
            updated, errors = _poll_live_quotes_via_second_aggregates(session)
            with _lock:
                ws_connected = _live_ws_state.get("connected")
                ws_error = _live_ws_state.get("last_error")
            logging.info(
                "[fetch cycle %d] REST poll updated=%d errors=%d (ws_connected=%s ws_error=%s)",
                cycle + 1, updated, errors, ws_connected, ws_error,
            )

        # ── Record trend point ────────────────────────────────
        now_mono = time.monotonic()
        if (now_mono - last_trend_at) >= max(1.0, float(REFRESH_INTERVAL)):
            _record_trend()
            last_trend_at = now_mono

        # ── Persist every PERSIST_INTERVAL ────────────────────
        if _last_persist is None:
            _last_persist = now_utc
        elif (now_utc - _last_persist).total_seconds() >= PERSIST_INTERVAL:
            _persist_history()
            _last_persist = now_utc

        cycle += 1
        time.sleep(max(0.2, LIVE_POLL_INTERVAL))


# ─────────────────────────────────────────────────────────────────────────────
# Flask routes
# ─────────────────────────────────────────────────────────────────────────────
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/health")
def api_health():
    with _lock:
        return jsonify({
            "status": "ok",
            "mode": _cache["mode"],
            "stocks_count": len(STOCKS),
            "last_updated": _cache["last_updated"],
            "error": _cache["error"],
            "historical_loaded_at": _historical_loaded_at,
            "historical_error": _historical_error,
            "historical_loading": _historical_loading,
            "live_ws": dict(_live_ws_state),
        })


@app.route("/api/stocks")
def api_stocks():
    """Return static metadata about tracked stocks."""
    return jsonify({"stocks": STOCKS})


@app.route("/api/data")
def api_data():
    """Return all current quotes for the table view."""
    with _lock:
        quotes = dict(_cache["quotes"])
        live_second_buffer = {
            sym: [dict(p) for p in _live_second_bars.get(sym, [])]
            for sym in SYMBOLS
        }
        live_trade_buffer = {
            sym: [dict(p) for p in _live_trade_ticks.get(sym, [])]
            for sym in SYMBOLS
        }
        return jsonify({
            "mode": _cache["mode"],
            "last_updated": _cache["last_updated"],
            "error": _cache["error"],
            "quotes": quotes,
            "live_buffer_seconds": LIVE_BUFFER_SECONDS,
            "live_second_buffer": live_second_buffer,
            "live_trade_buffer": live_trade_buffer,
            "stocks": STOCKS,
            "historical_loaded_at": _historical_loaded_at,
            "historical_error": _historical_error,
            "historical_loading": _historical_loading,
        })


@app.route("/api/trend/<symbol>")
def api_trend(symbol):
    """Return server-cached daily bars for selected range.

    Frontend calls this only when user selects a stock/range, so we avoid
    sending large payloads unless requested.
    """
    symbol = symbol.strip().upper()
    if symbol not in SYMBOL_INFO:
        return jsonify({"error": f"Unknown symbol: {symbol}"}), 404

    range_key = (request.args.get("range") or "1M").upper()
    valid_ranges = {"1D", "1W", "1M", "1Y", "5Y", "YTD"}
    if range_key not in valid_ranges:
        return jsonify({"error": f"Invalid range: {range_key}"}), 400

    precision = (request.args.get("precision") or "day").lower()
    valid_precisions = {"second", "minute", "hour", "day"}
    if precision not in valid_precisions:
        return jsonify({"error": f"Invalid precision: {precision}"}), 400

    with _lock:
        all_points = list(_daily_bars_cache.get(symbol, []))
        live_second_points = list(_live_second_bars.get(symbol, []))
        live_minute_points = _get_live_minute_points_snapshot(symbol)

    valid_points = [p for p in all_points if p.get("ts") is not None]
    valid_points.sort(key=lambda p: p.get("ts", 0))

    from_raw = request.args.get("from")
    to_raw = request.args.get("to")
    try:
        from_ts = _parse_date_bound_to_ts(from_raw, end_of_day=False)
        to_ts = _parse_date_bound_to_ts(to_raw, end_of_day=True)
    except Exception:
        return jsonify({"error": "Invalid from/to date format. Use YYYY-MM-DD or ISO datetime."}), 400

    now_ts = datetime.now(timezone.utc).timestamp()
    if from_ts is None or to_ts is None:
        start_dt = _resolve_range_start(range_key)
        start_ts_default = start_dt.timestamp()
        from_ts = from_ts if from_ts is not None else start_ts_default
        to_ts = to_ts if to_ts is not None else now_ts

    if precision == "second":
        # Today only, second precision (served from rolling live websocket buffer)
        now_dt = datetime.now(timezone.utc)
        day_start = datetime(now_dt.year, now_dt.month, now_dt.day, tzinfo=timezone.utc).timestamp()
        from_ts = max(from_ts, day_start)
        to_ts = min(to_ts, now_ts)
    elif precision == "minute":
        # Last 7 days max, minute precision
        seven_days_ago = now_ts - (7 * 24 * 60 * 60)
        from_ts = max(from_ts, seven_days_ago)
        to_ts = min(to_ts, now_ts)

    if to_ts < from_ts:
        return jsonify({"error": "Invalid bounds: 'to' must be greater than or equal to 'from'."}), 400

    warning = None

    if precision == "day":
        points = [p for p in valid_points if from_ts <= p.get("ts", 0) <= to_ts]

        trading_day_count = _resolve_trading_day_count(range_key)
        if trading_day_count is not None:
            points = points[-trading_day_count:]
    elif precision == "second":
        # Prefer websocket-backed second buffer to avoid chart blanking on transient
        # REST failures. Fall back to latest REST second, then to minute overlay.
        points = [p for p in live_second_points if from_ts <= p.get("ts", 0) <= to_ts]

        if not points:
            session = requests.Session()
            day_ymd = _ts_to_ymd(now_ts)
            latest = None
            try:
                latest = _fetch_latest_second_aggregate(session, symbol, day_ymd)
            except Exception as e:
                logging.warning("Latest second aggregate fetch failed for %s: %s", symbol, e)

            if latest is not None:
                points = [latest]
                ts_val = latest.get("ts")
                if ts_val is not None:
                    from_ts = float(ts_val)
                    to_ts = float(ts_val)
            else:
                minute_fallback = [p for p in live_minute_points if from_ts <= p.get("ts", 0) <= to_ts]
                if minute_fallback:
                    points = minute_fallback
                    warning = "Live second data temporarily unavailable; showing minute bars."
                else:
                    warning = "Live second data temporarily unavailable; keeping prior chart data on client."
    else:
        precision_map = {
            "minute": (1, "minute"),
            "hour": (1, "hour"),
        }
        multiplier, timespan = precision_map[precision]
        from_date = _ts_to_ymd(from_ts)
        to_date = _ts_to_ymd(to_ts)

        session = requests.Session()
        try:
            points = _fetch_symbol_aggregates(
                session=session,
                symbol=symbol,
                multiplier=multiplier,
                timespan=timespan,
                from_date=from_date,
                to_date=to_date,
            )
        except Exception as e:
            return jsonify({"error": f"Failed to fetch {precision} bars: {e}"}), 502

        points = [p for p in points if from_ts <= p.get("ts", 0) <= to_ts]

        if precision == "minute":
            # Merge new websocket-derived minute candles so minute view includes latest data.
            live_overlay = [p for p in live_minute_points if from_ts <= p.get("ts", 0) <= to_ts]
            points = _merge_points_by_ts(points, live_overlay)

    return jsonify({
        "symbol": symbol,
        "name": SYMBOL_INFO[symbol]["name"],
        "interval": "1d" if precision == "day" else precision,
        "precision": precision,
        "range": range_key,
        "history_scope": "server_cached_daily" if precision == "day" else "rest_plus_live_overlay",
        "from": _ts_to_ymd(from_ts),
        "to": _ts_to_ymd(to_ts),
        "total_cached_points": len(all_points),
        "live_second_buffer_points": len(live_second_points),
        "live_minute_buffer_points": len(live_minute_points),
        "historical_loading": _historical_loading,
        "historical_error": _historical_error,
        "warning": warning,
        "points": points,
    })


@app.route("/api/history")
def api_history():
    """List available history files (by date)."""
    try:
        files = os.listdir(HISTORY_DIR)
        days = sorted(f.replace(".json", "") for f in files if f.endswith(".json"))
        return jsonify({"days": days})
    except FileNotFoundError:
        return jsonify({"days": []})


@app.route("/api/history/<day>")
def api_history_day(day):
    """Return persisted history for a specific date."""
    filepath = os.path.join(HISTORY_DIR, f"{day}.json")
    if not os.path.exists(filepath):
        return jsonify({"error": f"No history for {day}"}), 404
    try:
        with open(filepath, "r") as f:
            data = json.load(f)
        return jsonify({"day": day, "data": data})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ─────────────────────────────────────────────────────────────────────────────
# Auth & User Routes
# ─────────────────────────────────────────────────────────────────────────────
@app.route("/register", methods=["GET", "POST"])
def register_page():
    if request.method == "POST":
        data = request.form
        username = data.get("username", "").strip()
        email = data.get("email", "").strip()
        password = data.get("password", "")
        success, result = register_user(username, email, password)
        if success:
            session["user_id"] = result.id
            flash("Registration successful! Welcome.")
            return redirect(url_for("profile_page"))
        flash(result)
    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login_page():
    if request.method == "POST":
        data = request.form
        username_or_email = data.get("username", "").strip()
        password = data.get("password", "")
        user = authenticate_user(username_or_email, password)
        if user:
            session["user_id"] = user.id
            return redirect(url_for("profile_page"))
        flash("Invalid credentials")
    return render_template("login.html")


@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("index"))


@app.route("/profile")
@login_required
def profile_page():
    return render_template("profile.html", user=request.current_user)


# ── Auth API endpoints (JSON) ────────────────────────────────────────────────
@app.route("/api/auth/register", methods=["POST"])
def api_register():
    data = request.get_json() or {}
    success, result = register_user(
        data.get("username", "").strip(),
        data.get("email", "").strip(),
        data.get("password", ""),
    )
    if success:
        session["user_id"] = result.id
        return jsonify({"success": True, "user": result.to_dict()})
    return jsonify({"success": False, "error": result}), 400


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    data = request.get_json() or {}
    user = authenticate_user(data.get("username", "").strip(), data.get("password", ""))
    if user:
        session["user_id"] = user.id
        return jsonify({"success": True, "user": user.to_dict()})
    return jsonify({"success": False, "error": "Invalid credentials"}), 401


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"success": True})


@app.route("/api/auth/me")
@login_required_json
def api_me():
    return jsonify({"user": request.current_user.to_dict()})


@app.route("/api/auth/regenerate-key", methods=["POST"])
@login_required_json
def api_regenerate_key():
    import secrets
    request.current_user.api_key = f"sk_live_{secrets.token_hex(24)}"
    db.session.commit()
    return jsonify({"success": True, "api_key": request.current_user.api_key})


# ─────────────────────────────────────────────────────────────────────────────
# Trading Routes
# ─────────────────────────────────────────────────────────────────────────────
@app.route("/trading")
@login_required
def trading_page():
    return render_template("trading.html", user=request.current_user)


@app.route("/api/trading/order", methods=["POST"])
@login_required_json
def api_create_order():
    data = request.get_json() or {}
    symbol = data.get("symbol", "")
    side = data.get("side", "")
    order_type = data.get("order_type", "")
    quantity = int(data.get("quantity", 0))
    limit_price = data.get("limit_price")
    if limit_price:
        limit_price = float(limit_price)

    success, result = trading_engine.create_order(
        request.current_user.id, symbol, side, order_type, quantity, limit_price
    )
    if success:
        return jsonify({"success": True, "order": result.to_dict()})
    return jsonify({"success": False, "error": result}), 400


@app.route("/api/trading/order/<int:order_id>/cancel", methods=["POST"])
@login_required_json
def api_cancel_order(order_id):
    success, result = trading_engine.cancel_order(request.current_user.id, order_id)
    if success:
        return jsonify({"success": True, "order": result.to_dict()})
    return jsonify({"success": False, "error": result}), 400


@app.route("/api/trading/orders")
@login_required_json
def api_get_orders():
    status_filter = request.args.get("status")
    query = Order.query.filter_by(user_id=request.current_user.id)
    if status_filter:
        query = query.filter(Order.status.in_(status_filter.split(",")))
    orders = query.order_by(Order.created_at.desc()).limit(100).all()
    return jsonify({"orders": [o.to_dict() for o in orders]})


@app.route("/api/trading/positions")
@login_required_json
def api_get_positions():
    positions = Position.query.filter_by(user_id=request.current_user.id).all()
    # Attach current price from cache
    result = []
    for p in positions:
        d = p.to_dict()
        quote = _cache.get("quotes", {}).get(p.symbol, {})
        d["current_price"] = quote.get("price")
        d["market_value"] = (quote.get("price") or 0) * p.quantity
        d["unrealized_pnl"] = ((quote.get("price") or 0) - p.avg_cost) * p.quantity if p.quantity > 0 else 0
        result.append(d)
    return jsonify({"positions": result})


@app.route("/api/trading/transactions")
@login_required_json
def api_get_transactions():
    txns = Transaction.query.filter_by(user_id=request.current_user.id) \
        .order_by(Transaction.created_at.desc()).limit(100).all()
    return jsonify({"transactions": [t.to_dict() for t in txns]})


@app.route("/api/trading/portfolio")
@login_required_json
def api_get_portfolio():
    user = request.current_user
    positions = Position.query.filter_by(user_id=user.id).all()
    total_position_value = 0
    total_cost = 0
    for p in positions:
        quote = _cache.get("quotes", {}).get(p.symbol, {})
        current_price = quote.get("price") or 0
        total_position_value += current_price * p.quantity
        total_cost += p.avg_cost * p.quantity

    return jsonify({
        "cash_balance": round(user.cash_balance, 2),
        "positions_value": round(total_position_value, 2),
        "total_value": round(user.cash_balance + total_position_value, 2),
        "total_cost": round(total_cost, 2),
        "unrealized_pnl": round(total_position_value - total_cost, 2),
    })


# ─────────────────────────────────────────────────────────────────────────────
# Startup
# ─────────────────────────────────────────────────────────────────────────────
_started = False
_ws_started = False


def _start_background_fetcher():
    global _started
    if _started:
        return
    _started = True
    thread = threading.Thread(target=_background_fetcher, daemon=True)
    thread.start()
    logging.info("Background fetcher thread started")


def _start_live_ws_streamer():
    global _ws_started
    if _ws_started:
        return
    _ws_started = True
    thread = threading.Thread(target=_run_live_ws_stream, daemon=True)
    thread.start()
    logging.info("Live websocket streamer thread started")


def _pid_is_running(pid):
    """Best-effort check whether a PID is alive."""
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _acquire_background_owner_lock():
    """Acquire process-level lock so only one worker starts background services."""
    global _bg_owner_lock_fd
    if _bg_owner_lock_fd is not None:
        return True

    lock_path = BACKGROUND_LOCK_FILE
    os.makedirs(os.path.dirname(lock_path), exist_ok=True)

    for _ in range(2):
        try:
            fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode("utf-8"))
            _bg_owner_lock_fd = fd
            logging.info("Acquired background owner lock: %s (pid=%s)", lock_path, os.getpid())
            return True
        except FileExistsError:
            # lock may be stale (left by crashed process)
            try:
                with open(lock_path, "r", encoding="utf-8") as f:
                    owner_pid_raw = f.read().strip()
                owner_pid = int(owner_pid_raw)
            except Exception:
                owner_pid = None

            # Same-process re-entry (e.g. repeated import/init in one worker):
            # treat as already-owned and keep background services enabled.
            if owner_pid == os.getpid():
                try:
                    _bg_owner_lock_fd = os.open(lock_path, os.O_RDWR)
                except Exception:
                    _bg_owner_lock_fd = None
                logging.info("Background owner lock already belongs to current pid=%s", owner_pid)
                return True

            if owner_pid and _pid_is_running(owner_pid):
                logging.info("Background owner lock held by pid=%s; skipping background threads", owner_pid)
                return False

            try:
                os.remove(lock_path)
                logging.warning("Removed stale background owner lock: %s", lock_path)
            except Exception:
                return False
        except Exception as e:
            logging.warning("Could not acquire background owner lock (%s): %s", lock_path, e)
            return False

    return False


def _release_background_owner_lock():
    """Release lock on process shutdown."""
    global _bg_owner_lock_fd
    if _bg_owner_lock_fd is None:
        return

    lock_path = BACKGROUND_LOCK_FILE
    try:
        os.close(_bg_owner_lock_fd)
    except Exception:
        pass
    _bg_owner_lock_fd = None

    try:
        os.remove(lock_path)
    except Exception:
        pass


def _start_background_services_once():
    """Start background services in exactly one process."""
    if not _acquire_background_owner_lock():
        return
    _start_background_fetcher()
    _start_live_ws_streamer()


# Starts when module is imported by gunicorn
atexit.register(_release_background_owner_lock)
_start_background_services_once()


if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=False)