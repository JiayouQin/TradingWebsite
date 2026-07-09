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
from datetime import datetime, timezone, timedelta
from urllib.parse import urljoin

import requests
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request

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
REFRESH_INTERVAL = int(os.getenv("REFRESH_INTERVAL", "15"))     # 30-second poll
PERSIST_INTERVAL = int(os.getenv("PERSIST_INTERVAL", "1800"))   # 30-minute save
MAX_TREND_POINTS = int(os.getenv("MAX_TREND_POINTS", "2880"))  # ~24 h of 30 s data
TICKER_BOOTSTRAP_MAX_PAGES = int(os.getenv("TICKER_BOOTSTRAP_MAX_PAGES", "50"))
HISTORICAL_START_DATE = os.getenv("HISTORICAL_START_DATE", "2000-01-01")
HISTORICAL_MAX_PAGES = int(os.getenv("HISTORICAL_MAX_PAGES", "500"))

app = Flask(__name__)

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

_last_persist = None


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

    price = _pick_price(
        after.get("price"),
        pre.get("price"),
        last_trade.get("p"),
        last_trade.get("price"),
        day.get("c"),
        day.get("close"),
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
        _cache["quotes"] = quotes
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
    logging.info("Background fetcher started (mode=live, %ds interval)", REFRESH_INTERVAL)

    _load_today_history()
    session = requests.Session()

    try:
        _bootstrap_all_tickers(session)
    except Exception as e:
        logging.warning("[bootstrap] all-tickers fetch failed: %s", e)

    try:
        _bootstrap_historical_daily_bars(session)
    except Exception as e:
        _historical_error = str(e)
        logging.warning("[bootstrap] daily history fetch failed: %s", e)

    cycle = 0
    while True:
        now_utc = datetime.now(timezone.utc)
        logging.info("[fetch cycle %d] attempt start (mode=live)", cycle + 1)

        # ── Fetch quotes ──────────────────────────────────────
        try:
            data = _fetch_live_quotes(session)
            _process_live_quotes(data)
            logging.info("[fetch cycle %d] live fetch success (%d quotes)",
                         cycle + 1, len(_cache.get("quotes", {})))
        except requests.HTTPError as e:
            _cache["error"] = f"HTTP {e.response.status_code}: {e.response.text[:200]}"
            logging.warning("API error: %s", _cache["error"])
            logging.warning("[fetch cycle %d] live fetch failed", cycle + 1)
        except Exception as e:
            _cache["error"] = str(e)
            logging.warning("API error: %s", e)
            logging.warning("[fetch cycle %d] live fetch failed", cycle + 1)

        # ── Record trend point ────────────────────────────────
        _record_trend()

        # ── Persist every PERSIST_INTERVAL ────────────────────
        if _last_persist is None:
            _last_persist = now_utc
        elif (now_utc - _last_persist).total_seconds() >= PERSIST_INTERVAL:
            _persist_history()
            _last_persist = now_utc

        cycle += 1
        time.sleep(REFRESH_INTERVAL)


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
        return jsonify({
            "mode": _cache["mode"],
            "last_updated": _cache["last_updated"],
            "error": _cache["error"],
            "quotes": quotes,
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

    with _lock:
        all_points = list(_daily_bars_cache.get(symbol, []))

    valid_points = [p for p in all_points if p.get("ts") is not None]
    valid_points.sort(key=lambda p: p.get("ts", 0))

    trading_day_count = _resolve_trading_day_count(range_key)
    if trading_day_count is not None:
        points = valid_points[-trading_day_count:]
    else:
        start_dt = _resolve_range_start(range_key)
        start_ts = start_dt.timestamp()
        points = [p for p in valid_points if p.get("ts") >= start_ts]

    return jsonify({
        "symbol": symbol,
        "name": SYMBOL_INFO[symbol]["name"],
        "interval": "1d",
        "range": range_key,
        "history_scope": "server_cached_daily",
        "total_cached_points": len(all_points),
        "historical_loading": _historical_loading,
        "historical_error": _historical_error,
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
# Startup
# ─────────────────────────────────────────────────────────────────────────────
_started = False


def _start_background_fetcher():
    global _started
    if _started:
        return
    _started = True
    thread = threading.Thread(target=_background_fetcher, daemon=True)
    thread.start()
    logging.info("Background fetcher thread started")


# Starts when module is imported by gunicorn
_start_background_fetcher()


if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=False)