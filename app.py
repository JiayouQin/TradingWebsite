"""
Stock Tracker Backend — Financial Modeling Prep (FMP) API

Architecture
─────────────
  • Background thread fetches live quotes from FMP /stable/quote
    every 6 s (respects 300 req/min rate limit). Returns real price,
    dayOpen, dayLow, dayHigh, volume, change for ALL tracked stocks
    in a single request.
  • Current quotes stored in memory (_cache["quotes"]).
  • 6-second-interval price history stored in memory (_trend).
  • History persisted to local JSON files every 30 minutes (data/history/).
  • Historical daily bars bootstrapped at startup from FMP /stable/historical-price-eod.
  • The browser only ever talks to our Flask backend — never to FMP.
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
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin

import requests
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request, session, redirect, url_for, flash

from models import db, User, Order, Position, Transaction, CashTransfer, BalanceSnapshot
from auth import (
    login_required,
    login_required_json,
    api_key_required_json,
    get_current_user,
    authenticate_user,
    register_user,
)
import trading_engine

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────
API_KEY = os.getenv("FMP_API_KEY", "").strip()
API_BASE = os.getenv("FMP_API_BASE", "https://financialmodelingprep.com/stable").rstrip("/")
if not API_KEY or API_KEY.lower() in ("demo", "test", "your_api_key_here", ""):
    raise RuntimeError("FMP_API_KEY is required.")

# 50 major US stocks.
STOCKS = [
    {"symbol": "AAPL",  "name": "Apple Inc.",               "sector": "Technology"},
    {"symbol": "MSFT",  "name": "Microsoft Corporation",    "sector": "Technology"},
    {"symbol": "GOOGL", "name": "Alphabet Inc.",            "sector": "Technology"},
    {"symbol": "AMZN",  "name": "Amazon.com, Inc.",         "sector": "Consumer"},
    {"symbol": "NVDA",  "name": "NVIDIA Corporation",       "sector": "Semiconductor"},
    {"symbol": "META",  "name": "Meta Platforms, Inc.",     "sector": "Technology"},
    {"symbol": "TSLA",  "name": "Tesla, Inc.",              "sector": "Automotive"},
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
    {"symbol": "JPM",   "name": "JPMorgan Chase & Co.",     "sector": "Financial"},
    {"symbol": "V",     "name": "Visa Inc.",                "sector": "Financial"},
    {"symbol": "UNH",   "name": "UnitedHealth Group",       "sector": "Healthcare"},
    {"symbol": "SNDK",  "name": "Sandisk Corporation",       "sector": "Technology"},
    {"symbol": "NFLX",  "name": "Netflix, Inc.",             "sector": "Communication"},
    {"symbol": "DIS",   "name": "The Walt Disney Company",   "sector": "Communication"},
    {"symbol": "AMC",   "name": "AMC Entertainment Holdings", "sector": "Communication"},
    {"symbol": "CSCO",  "name": "Cisco Systems, Inc.",       "sector": "Technology"},
    {"symbol": "ORCL",  "name": "Oracle Corporation",        "sector": "Technology"},
    {"symbol": "IBM",   "name": "International Business Machines", "sector": "Technology"},
    {"symbol": "ADBE",  "name": "Adobe Inc.",                "sector": "Technology"},
    {"symbol": "CRM",   "name": "Salesforce, Inc.",          "sector": "Technology"},
    {"symbol": "PYPL",  "name": "PayPal Holdings, Inc.",     "sector": "Financial"},
    {"symbol": "UBER",  "name": "Uber Technologies, Inc.",   "sector": "Technology"},
    {"symbol": "SHOP",  "name": "Shopify Inc.",              "sector": "Technology"},
    {"symbol": "COST",  "name": "Costco Wholesale Corporation", "sector": "Consumer"},
    {"symbol": "WMT",   "name": "Walmart Inc.",              "sector": "Consumer"},
    {"symbol": "HD",    "name": "The Home Depot, Inc.",      "sector": "Consumer"},
    {"symbol": "NKE",   "name": "NIKE, Inc.",                "sector": "Consumer"},
    {"symbol": "PEP",   "name": "PepsiCo, Inc.",             "sector": "Consumer"},
    {"symbol": "KO",    "name": "The Coca-Cola Company",     "sector": "Consumer"},
    {"symbol": "MCD",   "name": "McDonald's Corporation",     "sector": "Consumer"},
    {"symbol": "BA",    "name": "The Boeing Company",        "sector": "Industrial"},
    {"symbol": "CAT",   "name": "Caterpillar Inc.",          "sector": "Industrial"},
    {"symbol": "GE",    "name": "GE Aerospace",              "sector": "Industrial"},
    {"symbol": "XOM",   "name": "Exxon Mobil Corporation",   "sector": "Energy"},
    {"symbol": "CVX",   "name": "Chevron Corporation",       "sector": "Energy"},
    {"symbol": "PFE",   "name": "Pfizer Inc.",               "sector": "Healthcare"},
    {"symbol": "JNJ",   "name": "Johnson & Johnson",         "sector": "Healthcare"},
    {"symbol": "ABT",   "name": "Abbott Laboratories",       "sector": "Healthcare"},
    {"symbol": "T",     "name": "AT&T Inc.",                 "sector": "Communication"},
    {"symbol": "TMUS",  "name": "T-Mobile US, Inc.",         "sector": "Communication"},
    {"symbol": "VZ",    "name": "Verizon Communications",    "sector": "Communication"},
]

SYMBOLS = [s["symbol"] for s in STOCKS]
SYMBOL_SET = set(SYMBOLS)
SYMBOL_INFO = {s["symbol"]: s for s in STOCKS}

HISTORY_DIR = os.getenv("HISTORY_DIR", os.path.join(os.getcwd(), "data", "history"))
REFRESH_INTERVAL = int(os.getenv("REFRESH_INTERVAL", "6"))
LIVE_POLL_INTERVAL = float(os.getenv("LIVE_POLL_INTERVAL", "1"))
PERSIST_INTERVAL = int(os.getenv("PERSIST_INTERVAL", "1800"))
MAX_TREND_POINTS = int(os.getenv("MAX_TREND_POINTS", "2880"))
HISTORICAL_START_DATE = os.getenv("HISTORICAL_START_DATE", "2020-01-01")
HISTORICAL_MAX_PAGES = int(os.getenv("HISTORICAL_MAX_PAGES", "50"))

app = Flask(__name__)
app.secret_key = os.getenv("FLASK_SECRET_KEY", "dev-secret-change-in-production-abc123")

DATABASE_URL = os.getenv("DATABASE_URL", f"sqlite:///{os.path.join(os.getcwd(), 'data', 'stocktracker.db')}")
app.config["SQLALCHEMY_DATABASE_URI"] = DATABASE_URL
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
app.config["SQLALCHEMY_ENGINE_OPTIONS"] = {"pool_pre_ping": True}
db.init_app(app)

with app.app_context():
    db.create_all()

_lock = threading.Lock()

_cache = {
    "quotes": {},
    "last_updated": None,
    "error": None,
    "mode": "live",
}

_trend = {sym: [] for sym in SYMBOLS}
_ticker_universe = []
_ticker_universe_loaded_at = None
_daily_bars_cache = {sym: [] for sym in SYMBOLS}
_historical_loaded_at = None
_historical_error = None
_historical_loading = True

_last_persist = None
_last_balance_snapshot_at = None
BALANCE_SNAPSHOT_INTERVAL = 300

_bg_owner_lock_fd = None
BACKGROUND_LOCK_FILE = os.getenv(
    "BACKGROUND_LOCK_FILE",
    os.path.join(os.getcwd(), "data", "stock-tracker-bg.lock"),
)

# Rate limiting: FMP allows 300 requests/min. We limit to avoid hitting the ceiling.
# Thread-safe token-bucket approach.
_FMP_CALL_COUNT = 0
_FMP_CALL_RESET_AT = time.monotonic()
_fmp_rate_lock = threading.Lock()
_FMP_MAX_CALLS = 250  # leave 50 buffer below 300/min


def _fmp_get(path, params=None):
    """Make a rate-limited GET request to the FMP API (thread-safe)."""
    global _FMP_CALL_COUNT, _FMP_CALL_RESET_AT
    sleep_needed = 0.0
    with _fmp_rate_lock:
        now = time.monotonic()
        if now - _FMP_CALL_RESET_AT >= 60.0:
            _FMP_CALL_COUNT = 0
            _FMP_CALL_RESET_AT = now
        _FMP_CALL_COUNT += 1
        if _FMP_CALL_COUNT > _FMP_MAX_CALLS:
            sleep_needed = max(0.001, 60.0 - (now - _FMP_CALL_RESET_AT))
            logging.warning("[fmp-rate] Approaching limit (%d/300). Sleeping %.1fs", _FMP_CALL_COUNT, sleep_needed)
    # Sleep OUTSIDE the lock so other threads aren't blocked while we wait
    if sleep_needed > 0:
        time.sleep(sleep_needed)
        with _fmp_rate_lock:
            _FMP_CALL_COUNT = 0
            _FMP_CALL_RESET_AT = time.monotonic()
    p = dict(params or {})
    p["apikey"] = API_KEY
    url = f"{API_BASE}{path}"
    r = requests.get(url, params=p, timeout=20)
    r.raise_for_status()
    return r.json()


def _iso_from_ts(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


# ─────────────────────────────────────────────────────────────────────────────
# FMP Normalisers
# ─────────────────────────────────────────────────────────────────────────────
def _normalise_fmp_quote(raw):
    """Normalise a single stock quote from FMP /stable/quote endpoint.
    
    FMP quote fields: symbol, name, price, change, changesPercentage,
    dayLow, dayHigh, yearHigh, yearLow, marketCap, priceAvg50,
    priceAvg200, volume, avgVolume, open, previousClose, timestamp
    """
    if not isinstance(raw, dict): return None
    symbol = (raw.get("symbol") or "").upper()
    if symbol not in SYMBOL_SET: return None
    info = SYMBOL_INFO[symbol]
    price = raw.get("price")
    if price is None: return None
    try: price = float(price)
    except Exception: return None
    if not math.isfinite(price): return None
    day_open = raw.get("open")
    if day_open is not None:
        try: day_open = float(day_open)
        except Exception: day_open = None
        if day_open is not None and not math.isfinite(day_open): day_open = None
    prev_close = raw.get("previousClose")
    if prev_close is not None:
        try: prev_close = float(prev_close)
        except Exception: prev_close = None
        if prev_close is not None and not math.isfinite(prev_close): prev_close = None
    change = raw.get("change")
    if change is not None:
        try: change = float(change)
        except Exception: change = 0.0
        if not math.isfinite(change): change = 0.0
        change = round(change, 2)
    else:
        baseline = day_open if (day_open is not None and day_open > 0) else prev_close
        if baseline is None or baseline <= 0: baseline = price
        change = round(price - baseline, 2)
    change_pct = raw.get("changesPercentage")
    if change_pct is not None:
        try: change_pct = float(change_pct)
        except Exception: change_pct = round((change / (price - change)) * 100, 2) if (price - change) != 0 else 0.0
        if not math.isfinite(change_pct): change_pct = 0.0
    else:
        baseline = day_open if (day_open is not None and day_open > 0) else prev_close
        change_pct = round((change / baseline) * 100, 2) if baseline and baseline > 0 else 0.0
    day_low = raw.get("dayLow")
    if day_low is not None:
        try: day_low = float(day_low)
        except Exception: day_low = None
    day_high = raw.get("dayHigh")
    if day_high is not None:
        try: day_high = float(day_high)
        except Exception: day_high = None
    volume = raw.get("volume")
    if volume is not None:
        try: volume = int(float(volume))
        except Exception: volume = 0
    else:
        volume = 0
    return {"symbol": symbol, "name": info["name"], "sector": info["sector"],
            "price": price, "change": change, "changePercent": round(change_pct, 2),
            "dayOpen": day_open, "dayLow": day_low, "dayHigh": day_high,
            "volume": volume, "previousClose": prev_close,
            "marketCap": raw.get("marketCap")}


def _normalise_fmp_daily_bar(raw):
    """Normalise a single daily bar from FMP /stable/historical-price-eod.
    
    Fields: date, open, high, low, close, volume
    """
    if not isinstance(raw, dict): return None
    date_str = raw.get("date") or raw.get("Date") or ""
    if not date_str: return None
    try:
        dt = datetime.fromisoformat(date_str[:10])
        dt = dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None
    ts = dt.timestamp()
    o, h, l, c = raw.get("open"), raw.get("high"), raw.get("low"), raw.get("close")
    if any(v is None for v in (o, h, l, c)): return None
    try: o, h, l, c = float(o), float(h), float(l), float(c)
    except Exception: return None
    if not all(math.isfinite(v) for v in (o, h, l, c)): return None
    v = raw.get("volume")
    try: volume = int(float(v)) if v is not None else 0
    except Exception: volume = 0
    return {"t": dt.isoformat(), "ts": ts, "o": o, "h": h, "l": l, "c": c, "v": volume}


# ─────────────────────────────────────────────────────────────────────────────
# Quote & History Fetching
# ─────────────────────────────────────────────────────────────────────────────
def _fetch_fmp_quotes():
    """Fetch live quotes for all tracked symbols from FMP /stable/quote.
    
    Free plan only supports one symbol per request, so we fetch concurrently
    using a thread pool (8 workers) for speed.
    """
    def _fetch_one(symbol):
        try:
            results = _fmp_get("/quote", params={"symbol": symbol})
            if isinstance(results, list):
                return results
        except Exception as e:
            logging.warning("[fmp] Quote fetch failed for %s: %s", symbol, e)
        return []

    all_results = []
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(_fetch_one, sym) for sym in SYMBOLS]
        for future in as_completed(futures):
            all_results.extend(future.result())
    return all_results


def _process_quotes(raw_list):
    """Process a list of raw FMP quote dicts into _cache["quotes"]."""
    now_iso = datetime.now(timezone.utc).isoformat()
    quotes = {}
    for raw in raw_list:
        q = _normalise_fmp_quote(raw)
        if q: quotes[q["symbol"]] = q
    with _lock:
        if quotes:
            prev_quotes = dict(_cache.get("quotes") or {})
            merged = {}
            for sym in SYMBOLS:
                if sym in quotes: merged[sym] = quotes[sym]
                elif sym in prev_quotes: merged[sym] = prev_quotes[sym]
            _cache["quotes"] = merged
            _cache["last_updated"] = now_iso
            _cache["error"] = None
            logging.info("[quotes] Refreshed %d/%d symbols", len(quotes), len(SYMBOLS))
        elif not _cache.get("quotes"):
            _cache["error"] = "No quote rows returned from FMP"


def _fetch_fmp_daily_history(symbol, from_date, to_date):
    """Fetch daily OHLCV history for a symbol from FMP /stable/historical-price-eod/full.
    
    Returns a flat list of bars. We filter to the date range client-side.
    """
    try:
        results = _fmp_get("/historical-price-eod/full", params={"symbol": symbol})
        if not isinstance(results, list): return []
        bars = []
        for raw in results:
            b = _normalise_fmp_daily_bar(raw)
            if b and b.get("ts"):
                ts = b["ts"]
                from_ts = datetime.strptime(from_date, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() if from_date else 0
                to_ts = datetime.strptime(to_date, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() if to_date else float('inf')
                if from_ts <= ts <= to_ts:
                    bars.append(b)
        bars.sort(key=lambda p: p.get("ts", 0))
        return bars
    except Exception as e:
        logging.warning("[fmp] History fetch failed for %s: %s", symbol, e)
        return []


def _bootstrap_historical_daily_bars(session):
    """Load historical daily bars for all symbols at startup.
    
    Note: FMP free plan may return 403 for historical data.
    The app works fine without it — live quotes still function.
    """
    global _historical_loaded_at, _historical_error, _historical_loading
    _historical_loading = True
    _historical_error = None
    errors = []
    for symbol in SYMBOLS:
        try:
            bars = _fetch_fmp_daily_history(symbol, HISTORICAL_START_DATE, datetime.now(timezone.utc).strftime("%Y-%m-%d"))
            with _lock:
                _daily_bars_cache[symbol] = bars
            logging.info("[bootstrap] %s daily bars: %d", symbol, len(bars))
        except requests.exceptions.HTTPError as http_err:
            if http_err.response.status_code == 403:
                msg = f"{symbol}: Historical data not available (403) - requires upgraded FMP plan"
                errors.append(msg)
                if len(errors) == 1:
                    logging.warning("[bootstrap] %s", msg)
                    logging.info("[bootstrap] Skipping remaining historical fetches. Chart will use live trend data only.")
                    break  # All will fail, skip the rest
            else:
                errors.append(f"{symbol}: {http_err}")
        except Exception as e:
            errors.append(f"{symbol}: {e}")
    _historical_loaded_at = datetime.now(timezone.utc).isoformat()
    _historical_loading = False
    _historical_error = "; ".join(errors[:5]) if errors else None
    if _historical_error:
        logging.warning("[bootstrap] Historical data unavailable. Live quotes will still work.")


# ─────────────────────────────────────────────────────────────────────────────
# Trend Recording & Persistence
# ─────────────────────────────────────────────────────────────────────────────
def _record_trend():
    now = datetime.now(timezone.utc)
    ts = now.timestamp()
    with _lock:
        for sym, q in _cache["quotes"].items():
            price = q.get("price")
            if price is None: continue
            jitter = price * random.gauss(0, 0.0005)
            trend_price = round(price + jitter, 2)
            point = {"t": now.isoformat(), "ts": ts, "price": trend_price, "volume": q.get("volume") or 0}
            buf = _trend.setdefault(sym, [])
            buf.append(point)
            if len(buf) > MAX_TREND_POINTS:
                _trend[sym] = buf[-MAX_TREND_POINTS:]


def _persist_history():
    try:
        os.makedirs(HISTORY_DIR, exist_ok=True)
        day_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        filepath = os.path.join(HISTORY_DIR, f"{day_str}.json")
        existing = {}
        if os.path.exists(filepath):
            try:
                with open(filepath, "r") as f: existing = json.load(f)
            except Exception:
                existing = {}
        with _lock:
            for sym, points in _trend.items():
                if not points: continue
                prev = existing.get(sym, [])
                seen = {p["ts"] for p in prev}
                merged = prev + [p for p in points if p["ts"] not in seen]
                merged.sort(key=lambda p: p["ts"])
                existing[sym] = merged
        with open(filepath, "w") as f:
            json.dump(existing, f)
        logging.info("Persisted history to %s", filepath)
    except Exception as e:
        logging.error("Failed to persist history: %s", e)


def _load_today_history():
    day_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    filepath = os.path.join(HISTORY_DIR, f"{day_str}.json")
    if not os.path.exists(filepath): return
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


def _record_balance_snapshots():
    global _last_balance_snapshot_at
    now_utc = datetime.now(timezone.utc)
    if _last_balance_snapshot_at is not None:
        if (now_utc - _last_balance_snapshot_at).total_seconds() < BALANCE_SNAPSHOT_INTERVAL:
            return
    _last_balance_snapshot_at = now_utc
    try:
        with app.app_context():
            users = User.query.all()
            for user in users:
                positions = Position.query.filter_by(user_id=user.id).all()
                portfolio_value = 0.0
                for p in positions:
                    quote = _cache.get("quotes", {}).get(p.symbol, {})
                    portfolio_value += (quote.get("price") or 0) * p.quantity
                total_value = user.cash_balance + portfolio_value
                snap = BalanceSnapshot(
                    user_id=user.id, cash_balance=user.cash_balance,
                    portfolio_value=portfolio_value, total_value=total_value,
                )
                db.session.add(snap)
            db.session.commit()
    except Exception as e:
        logging.warning("[balance] Failed: %s", e)


# ─────────────────────────────────────────────────────────────────────────────
# Background Fetcher
# ─────────────────────────────────────────────────────────────────────────────
def _background_fetcher():
    global _last_persist, _historical_error
    logging.info("[fetcher] Started (refresh=%ss, live_poll=%ss)", REFRESH_INTERVAL, LIVE_POLL_INTERVAL)
    _load_today_history()

    # Bootstrap historical daily bars
    session = requests.Session()
    try:
        _bootstrap_historical_daily_bars(session)
    except Exception as e:
        _historical_error = str(e)

    # Initial quotes fetch
    try:
        raw = _fetch_fmp_quotes()
        _process_quotes(raw)
        logging.info("[fetcher] Initial quotes loaded")
    except Exception as e:
        logging.warning("[fetcher] Initial quotes failed: %s", e)

    cycle = 0
    last_trend_at = 0.0
    last_refresh_at = 0.0
    while True:
        now_utc = datetime.now(timezone.utc)
        now_mono = time.monotonic()

        # Refresh quotes periodically
        if (now_mono - last_refresh_at) >= max(1.0, float(REFRESH_INTERVAL)):
            last_refresh_at = now_mono
            try:
                raw = _fetch_fmp_quotes()
                _process_quotes(raw)
                # Process trading orders with latest prices
                with _lock:
                    quotes_snapshot = dict(_cache.get("quotes", {}))
                tick_ts = datetime.now(timezone.utc).timestamp()
                for sym, q in quotes_snapshot.items():
                    price = q.get("price")
                    if price is not None:
                        try:
                            with app.app_context():
                                trading_engine.process_tick(
                                    sym, price, tick_ts,
                                    volume=q.get("volume") or 0,
                                    day_low=q.get("dayLow"),
                                    day_high=q.get("dayHigh"),
                                )
                        except Exception as tick_err:
                            logging.debug("[fetcher] process_tick error for %s: %s", sym, tick_err)
            except Exception as e:
                logging.warning("[fetcher] Quote refresh error: %s", e)

        # Record trend data
        if (now_mono - last_trend_at) >= max(1.0, float(REFRESH_INTERVAL)):
            _record_trend()
            last_trend_at = now_mono

        _record_balance_snapshots()

        if _last_persist is None:
            _last_persist = now_utc
        elif (now_utc - _last_persist).total_seconds() >= PERSIST_INTERVAL:
            _persist_history()
            _last_persist = now_utc

        cycle += 1
        time.sleep(max(0.2, LIVE_POLL_INTERVAL))


# ─────────────────────────────────────────────────────────────────────────────
# Flask Routes
# ─────────────────────────────────────────────────────────────────────────────

def _resolve_range_start(range_key, now_utc=None):
    now_utc = now_utc or datetime.now(timezone.utc)
    rk = (range_key or "1M").upper()
    start_of_year = datetime(now_utc.year, 1, 1, tzinfo=timezone.utc)
    if rk == "1D": return now_utc - timedelta(days=1)
    if rk == "1W": return now_utc - timedelta(days=7)
    if rk == "1M": return now_utc - timedelta(days=30)
    if rk == "1Y": return now_utc - timedelta(days=365)
    if rk == "5Y": return now_utc - timedelta(days=365 * 5)
    if rk == "YTD": return start_of_year
    return now_utc - timedelta(days=30)


def _resolve_trading_day_count(range_key):
    rk = (range_key or "").upper()
    if rk == "1W": return 7
    if rk == "1M": return 31
    return None


def _parse_date_bound_to_ts(raw_value, end_of_day=False):
    if not raw_value: return None
    v = str(raw_value).strip()
    if not v: return None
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
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/health")
def api_health():
    with _lock:
        return jsonify({
            "status": "ok", "mode": _cache["mode"], "stocks_count": len(STOCKS),
            "last_updated": _cache["last_updated"], "error": _cache["error"],
            "historical_loaded_at": _historical_loaded_at, "historical_error": _historical_error,
            "historical_loading": _historical_loading,
        })


@app.route("/api/stocks")
def api_stocks():
    return jsonify({"stocks": STOCKS})


@app.route("/api/data")
def api_data():
    with _lock:
        quotes = dict(_cache["quotes"])
        return jsonify({
            "mode": _cache["mode"], "last_updated": _cache["last_updated"],
            "error": _cache["error"], "quotes": quotes, "stocks": STOCKS,
            "live_trade_buffer": {}, "live_second_buffer": {},
            "live_buffer_seconds": 0,
            "historical_loaded_at": _historical_loaded_at,
            "historical_error": _historical_error, "historical_loading": _historical_loading,
        })


@app.route("/api/trend/<symbol>")
def api_trend(symbol):
    symbol = symbol.strip().upper()
    if symbol not in SYMBOL_INFO:
        return jsonify({"error": f"Unknown symbol: {symbol}"}), 404
    range_key = (request.args.get("range") or "1M").upper()
    if range_key not in ("1D", "1W", "1M", "1Y", "5Y", "YTD"):
        return jsonify({"error": f"Invalid range: {range_key}"}), 400
    precision = (request.args.get("precision") or "day").lower()
    if precision not in ("second", "minute", "hour", "day"):
        return jsonify({"error": f"Invalid precision: {precision}"}), 400

    with _lock:
        all_points = list(_daily_bars_cache.get(symbol, []))

    valid_points = [p for p in all_points if p.get("ts") is not None]
    valid_points.sort(key=lambda p: p.get("ts", 0))

    from_raw, to_raw = request.args.get("from"), request.args.get("to")
    try:
        from_ts = _parse_date_bound_to_ts(from_raw, end_of_day=False)
        to_ts = _parse_date_bound_to_ts(to_raw, end_of_day=True)
    except Exception:
        return jsonify({"error": "Invalid from/to date format."}), 400

    now_ts = datetime.now(timezone.utc).timestamp()
    if from_ts is None or to_ts is None:
        start_dt = _resolve_range_start(range_key)
        from_ts = from_ts or start_dt.timestamp()
        to_ts = to_ts or now_ts

    if precision == "day":
        points = [p for p in valid_points if from_ts <= p.get("ts", 0) <= to_ts]
        cnt = _resolve_trading_day_count(range_key)
        if cnt is not None:
            points = points[-cnt:]
    elif precision in ("minute", "hour"):
        # FMP doesn't provide free minute/hour data; fall back to daily for now
        points = [p for p in valid_points if from_ts <= p.get("ts", 0) <= to_ts]
        cnt = _resolve_trading_day_count(range_key)
        if cnt is not None:
            points = points[-cnt:]
    else:
        points = []

    return jsonify({
        "symbol": symbol, "name": SYMBOL_INFO[symbol]["name"],
        "interval": "1d", "precision": precision, "range": range_key,
        "from": _ts_to_ymd(from_ts), "to": _ts_to_ymd(to_ts),
        "total_cached_points": len(all_points),
        "points": points, "historical_loading": _historical_loading,
        "historical_error": _historical_error,
    })


@app.route("/api/recent-trades")
def api_recent_trades():
    """Return recent market prints (time & sales tape) for the Live Trades feed.

    This shows current market activity generated from live price ticks —
    NOT database orders. It represents simulated real trades happening
    in the market across all tracked symbols.
    """
    limit = min(max(int(request.args.get("limit", 30)), 1), 100)
    trades = trading_engine.get_recent_trades(limit=limit)
    return jsonify({"trades": trades, "count": len(trades)})


@app.route("/api/history")
def api_history():
    try:
        files = os.listdir(HISTORY_DIR)
        return jsonify({"days": sorted(f.replace(".json", "") for f in files if f.endswith(".json"))})
    except FileNotFoundError:
        return jsonify({"days": []})


@app.route("/api/history/<day>")
def api_history_day(day):
    filepath = os.path.join(HISTORY_DIR, f"{day}.json")
    if not os.path.exists(filepath):
        return jsonify({"error": f"No history for {day}"}), 404
    try:
        with open(filepath, "r") as f:
            data = json.load(f)
        return jsonify({"day": day, "data": data})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ── Auth ──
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
            flash("Registration successful!")
            return redirect(url_for("profile_page"))
        flash(result)
    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login_page():
    if request.method == "POST":
        user = authenticate_user(request.form.get("username", "").strip(), request.form.get("password", ""))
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


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    data = request.get_json() or {}
    success, result = register_user(data.get("username", "").strip(), data.get("email", "").strip(), data.get("password", ""))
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


# ── Trading ──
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
    limit_price = float(data["limit_price"]) if data.get("limit_price") else None
    success, result = trading_engine.create_order(request.current_user.id, symbol, side, order_type, quantity, limit_price)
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
    return jsonify({"orders": [o.to_dict() for o in query.order_by(Order.created_at.desc()).limit(100).all()]})


@app.route("/api/trading/positions")
@login_required_json
def api_get_positions():
    positions = Position.query.filter_by(user_id=request.current_user.id).all()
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
    txns = Transaction.query.filter_by(user_id=request.current_user.id).order_by(Transaction.created_at.desc()).limit(100).all()
    return jsonify({"transactions": [t.to_dict() for t in txns]})


@app.route("/api/trading/portfolio")
@login_required_json
def api_get_portfolio():
    user = request.current_user
    positions = Position.query.filter_by(user_id=user.id).all()
    total_position_value = total_cost = 0
    for p in positions:
        current_price = _cache.get("quotes", {}).get(p.symbol, {}).get("price") or 0
        total_position_value += current_price * p.quantity
        total_cost += p.avg_cost * p.quantity
    return jsonify({
        "cash_balance": round(user.cash_balance, 2),
        "positions_value": round(total_position_value, 2),
        "total_value": round(user.cash_balance + total_position_value, 2),
        "total_cost": round(total_cost, 2),
        "unrealized_pnl": round(total_position_value - total_cost, 2),
    })


@app.route("/api/trading/transfer", methods=["POST"])
@login_required_json
def api_transfer_cash():
    data = request.get_json() or {}
    recipient_raw = (data.get("recipient") or data.get("username") or data.get("email") or "").strip()
    note = (data.get("note") or "").strip()
    try:
        amount = float(data.get("amount", 0))
    except Exception:
        return jsonify({"success": False, "error": "Amount must be numeric"}), 400
    if not recipient_raw:
        return jsonify({"success": False, "error": "Recipient is required"}), 400
    if amount <= 0:
        return jsonify({"success": False, "error": "Amount must be > 0"}), 400
    sender = request.current_user
    recipient = User.query.filter((User.username == recipient_raw) | (User.email == recipient_raw)).first()
    if not recipient:
        return jsonify({"success": False, "error": "Recipient not found"}), 404
    if recipient.id == sender.id:
        return jsonify({"success": False, "error": "Cannot transfer to yourself"}), 400
    if sender.cash_balance < amount:
        return jsonify({"success": False, "error": "Insufficient cash"}), 400
    transfer = CashTransfer(sender_id=sender.id, receiver_id=recipient.id, amount=amount, note=note or None)
    sender.cash_balance -= amount
    recipient.cash_balance += amount
    db.session.add(transfer)
    db.session.commit()
    return jsonify({"success": True, "transfer": transfer.to_dict(), "sender_balance": round(sender.cash_balance, 2)})


@app.route("/api/trading/transfers")
@login_required_json
def api_get_transfers():
    user = request.current_user
    rows = CashTransfer.query.filter(
        (CashTransfer.sender_id == user.id) | (CashTransfer.receiver_id == user.id)
    ).order_by(CashTransfer.created_at.desc()).limit(100).all()
    out = []
    for tr in rows:
        sender = User.query.get(tr.sender_id)
        receiver = User.query.get(tr.receiver_id)
        direction = "OUT" if tr.sender_id == user.id else "IN"
        out.append({
            **tr.to_dict(), "direction": direction,
            "sender_username": sender.username if sender else None,
            "receiver_username": receiver.username if receiver else None,
        })
    return jsonify({"transfers": out})


# ── Balance History API ──
@app.route("/api/user/balance-history")
@login_required_json
def api_balance_history():
    range_key = (request.args.get("range") or "1M").upper()
    if range_key not in ("1D", "1W", "1M", "1Y", "YTD"):
        return jsonify({"error": "Invalid range"}), 400
    start_dt = _resolve_range_start(range_key)
    snaps = BalanceSnapshot.query.filter(
        BalanceSnapshot.user_id == request.current_user.id,
        BalanceSnapshot.created_at >= start_dt.isoformat(),
    ).order_by(BalanceSnapshot.created_at.asc()).all()
    user = request.current_user
    positions = Position.query.filter_by(user_id=user.id).all()
    portfolio_value = 0.0
    for p in positions:
        quote = _cache.get("quotes", {}).get(p.symbol, {})
        portfolio_value += (quote.get("price") or 0) * p.quantity
    history = [s.to_dict() for s in snaps]
    history.append({
        "id": None, "user_id": user.id,
        "cash_balance": round(user.cash_balance, 2),
        "portfolio_value": round(portfolio_value, 2),
        "total_value": round(user.cash_balance + portfolio_value, 2),
        "created_at": datetime.now(timezone.utc).isoformat(),
    })
    return jsonify({
        "range": range_key, "snapshots": history, "count": len(history),
        "current": {
            "cash_balance": round(user.cash_balance, 2),
            "portfolio_value": round(portfolio_value, 2),
            "total_value": round(user.cash_balance + portfolio_value, 2),
        },
    })


# ── REST API ──
def _rest_ok(data=None, status=200, **extra):
    payload = {"success": True}
    if data is not None:
        payload["data"] = data
    payload.update(extra)
    return jsonify(payload), status


def _rest_error(message, status=400, code=None, **extra):
    payload = {"success": False, "error": message}
    if code:
        payload["code"] = code
    payload.update(extra)
    return jsonify(payload), status


def _symbol_info_or_error(symbol):
    sym = (symbol or "").strip().upper()
    if sym not in SYMBOL_INFO:
        return None, _rest_error(f"Unknown symbol: {sym}", status=404, code="symbol_not_found")
    return sym, None


def _portfolio_snapshot_for_user(user):
    positions = Position.query.filter_by(user_id=user.id).all()
    total_position_value = total_cost = 0.0
    holdings = []
    for p in positions:
        quote = _cache.get("quotes", {}).get(p.symbol, {})
        current_price = quote.get("price") or 0.0
        market_value = current_price * p.quantity
        cost_basis = p.avg_cost * p.quantity
        unrealized_pnl = market_value - cost_basis
        total_position_value += market_value
        total_cost += cost_basis
        holdings.append({
            **p.to_dict(), "current_price": current_price,
            "market_value": round(market_value, 2),
            "unrealized_pnl": round(unrealized_pnl, 2),
        })
    return {
        "user": {"id": user.id, "username": user.username, "email": user.email},
        "cash_balance": round(user.cash_balance, 2),
        "positions_value": round(total_position_value, 2),
        "total_value": round(user.cash_balance + total_position_value, 2),
        "total_cost": round(total_cost, 2),
        "unrealized_pnl": round(total_position_value - total_cost, 2),
        "positions": holdings,
    }


@app.route("/api/rest/docs")
def api_rest_docs():
    return _rest_ok({
        "authentication": {"api_key_header": "X-API-Key: <key>", "authorization_header": "Authorization: Bearer <key>"},
        "public_endpoints": [
            "GET /api/rest/docs", "GET /api/rest/health", "GET /api/rest/stocks",
            "GET /api/rest/stocks/<symbol>/quote", "GET /api/rest/stocks/<symbol>/history",
        ],
        "api_key_endpoints": [
            "GET /api/rest/account", "GET /api/rest/account/portfolio",
            "GET /api/rest/account/positions", "GET /api/rest/account/orders",
            "POST /api/rest/account/orders", "POST /api/rest/account/orders/<id>/cancel",
            "GET /api/rest/account/transactions",
        ],
    })


@app.route("/api/rest/health")
def api_rest_health():
    with _lock:
        return _rest_ok({
            "status": "ok", "mode": _cache.get("mode"), "last_updated": _cache.get("last_updated"),
            "error": _cache.get("error"), "stocks_count": len(STOCKS),
            "historical_loading": _historical_loading, "historical_error": _historical_error,
            "historical_loaded_at": _historical_loaded_at,
        })


@app.route("/api/rest/stocks")
def api_rest_stocks():
    include_quotes = (request.args.get("include_quotes") or "false").strip().lower() in ("1", "true", "yes", "on")
    payload = {"stocks": STOCKS, "count": len(STOCKS)}
    if include_quotes:
        with _lock:
            payload["quotes"] = dict(_cache.get("quotes", {}))
            payload["last_updated"] = _cache.get("last_updated")
    return _rest_ok(payload)


@app.route("/api/rest/stocks/quotes")
def api_rest_stocks_quotes():
    symbols_param = (request.args.get("symbols") or "").strip().upper()
    with _lock:
        all_quotes = dict(_cache.get("quotes", {}))
        last_updated = _cache.get("last_updated")
    if symbols_param:
        wanted = {s.strip() for s in symbols_param.split(",") if s.strip()}
        result = {sym: q for sym, q in all_quotes.items() if sym in wanted}
    else:
        result = dict(all_quotes)
    return _rest_ok({"quotes": result, "count": len(result), "last_updated": last_updated})


@app.route("/api/rest/stocks/<symbol>/quote")
def api_rest_stock_quote(symbol):
    symbol, err = _symbol_info_or_error(symbol)
    if err:
        return err
    with _lock:
        quote = dict(_cache.get("quotes", {}).get(symbol, {}))
        last_updated = _cache.get("last_updated")
    if not quote:
        return _rest_error(f"No live quote available for {symbol}", status=404, code="quote_not_available")
    return _rest_ok({
        "symbol": symbol, "name": SYMBOL_INFO[symbol]["name"],
        "sector": SYMBOL_INFO[symbol]["sector"], "quote": quote, "last_updated": last_updated,
    })


@app.route("/api/rest/stocks/<symbol>/history")
def api_rest_stock_history(symbol):
    symbol, err = _symbol_info_or_error(symbol)
    if err:
        return err
    range_key = (request.args.get("range") or "1M").upper()
    if range_key not in ("1D", "1W", "1M", "1Y", "5Y", "YTD"):
        return _rest_error(f"Invalid range: {range_key}", 400, "invalid_range")
    from_raw, to_raw = request.args.get("from"), request.args.get("to")
    try:
        from_ts = _parse_date_bound_to_ts(from_raw, end_of_day=False)
        to_ts = _parse_date_bound_to_ts(to_raw, end_of_day=True)
    except Exception:
        return _rest_error("Invalid date format", 400, "invalid_date_bounds")
    now_ts = datetime.now(timezone.utc).timestamp()
    if from_ts is None or to_ts is None:
        start_dt = _resolve_range_start(range_key)
        from_ts = from_ts or start_dt.timestamp()
        to_ts = to_ts or now_ts
    with _lock:
        points = [p for p in _daily_bars_cache.get(symbol, []) if from_ts <= p.get("ts", 0) <= to_ts]
    cnt = _resolve_trading_day_count(range_key)
    if cnt is not None:
        points = points[-cnt:]
    return _rest_ok({
        "symbol": symbol, "range": range_key, "precision": "day",
        "from": _ts_to_ymd(from_ts), "to": _ts_to_ymd(to_ts),
        "points": points, "count": len(points),
    })


@app.route("/api/rest/account")
@api_key_required_json
def api_rest_account():
    user = request.current_user
    return _rest_ok({
        "id": user.id, "username": user.username, "email": user.email,
        "api_key": user.api_key, "cash_balance": round(user.cash_balance, 2),
    })


@app.route("/api/rest/account/portfolio")
@api_key_required_json
def api_rest_account_portfolio():
    return _rest_ok(_portfolio_snapshot_for_user(request.current_user))


@app.route("/api/rest/account/positions")
@api_key_required_json
def api_rest_account_positions():
    positions = Position.query.filter_by(user_id=request.current_user.id).all()
    rows = []
    for p in positions:
        quote = _cache.get("quotes", {}).get(p.symbol, {})
        cp = quote.get("price")
        market_value = (cp or 0) * p.quantity
        unrealized_pnl = ((cp or 0) - p.avg_cost) * p.quantity if p.quantity > 0 else 0
        rows.append({**p.to_dict(), "current_price": cp, "market_value": round(market_value, 2), "unrealized_pnl": round(unrealized_pnl, 2)})
    return _rest_ok({"positions": rows, "count": len(rows)})


@app.route("/api/rest/account/orders")
@api_key_required_json
def api_rest_account_orders():
    user = request.current_user
    status_filter = (request.args.get("status") or "").strip()
    symbol_filter = (request.args.get("symbol") or "").strip().upper()
    limit = min(max(int(request.args.get("limit", 100)), 1), 500)
    query = Order.query.filter_by(user_id=user.id)
    if status_filter:
        statuses = [s.strip().upper() for s in status_filter.split(",") if s.strip()]
        if statuses:
            query = query.filter(Order.status.in_(statuses))
    if symbol_filter:
        query = query.filter(Order.symbol == symbol_filter)
    return _rest_ok({
        "orders": [o.to_dict() for o in query.order_by(Order.created_at.desc()).limit(limit).all()],
        "count": len(query.all()),
    })


@app.route("/api/rest/account/orders/<int:order_id>")
@api_key_required_json
def api_rest_account_order_by_id(order_id):
    order = Order.query.filter_by(id=order_id, user_id=request.current_user.id).first()
    if not order:
        return _rest_error("Order not found", status=404, code="order_not_found")
    return _rest_ok({"order": order.to_dict()})


@app.route("/api/rest/account/orders", methods=["POST"])
@api_key_required_json
def api_rest_account_create_order():
    data = request.get_json() or {}
    symbol = (data.get("symbol") or "").strip().upper()
    side = (data.get("side") or "").strip().upper()
    order_type = (data.get("order_type") or "MARKET").strip().upper()
    try:
        quantity = int(data.get("quantity", 0))
    except Exception:
        return _rest_error("Quantity must be an integer", 400, "invalid_quantity")
    limit_price = data.get("limit_price")
    if limit_price is not None and str(limit_price).strip() != "":
        try:
            limit_price = float(limit_price)
        except Exception:
            return _rest_error("Limit price must be numeric", 400, "invalid_limit_price")
    else:
        limit_price = None
    success, result = trading_engine.create_order(request.current_user.id, symbol, side, order_type, quantity, limit_price)
    if not success:
        return _rest_error(result, 400, "order_rejected")
    return _rest_ok({"order": result.to_dict()}, status=201)


@app.route("/api/rest/account/orders/<int:order_id>/cancel", methods=["POST"])
@api_key_required_json
def api_rest_account_cancel_order(order_id):
    success, result = trading_engine.cancel_order(request.current_user.id, order_id)
    if not success:
        status = 404 if "not found" in str(result).lower() else 400
        return _rest_error(result, status=status, code="cancel_failed")
    return _rest_ok({"order": result.to_dict()})


@app.route("/api/rest/account/transactions")
@api_key_required_json
def api_rest_account_transactions():
    limit = min(max(int(request.args.get("limit", 100)), 1), 500)
    txns = Transaction.query.filter_by(user_id=request.current_user.id).order_by(Transaction.created_at.desc()).limit(limit).all()
    return _rest_ok({"transactions": [t.to_dict() for t in txns], "count": len(txns)})


@app.route("/api/rest/stocks/<symbol>/orders/current")
@api_key_required_json
def api_rest_current_orders_for_symbol(symbol):
    symbol, err = _symbol_info_or_error(symbol)
    if err:
        return err
    orders = Order.query.filter(
        Order.user_id == request.current_user.id, Order.symbol == symbol,
        Order.status.in_(["OPEN", "PARTIAL"]),
    ).order_by(Order.created_at.desc()).all()
    return _rest_ok({"symbol": symbol, "orders": [o.to_dict() for o in orders], "count": len(orders)})


# ── Startup ──
_started = False


def _start_background_fetcher():
    global _started
    if _started:
        return
    _started = True
    threading.Thread(target=_background_fetcher, daemon=True).start()


def _pid_is_running(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _acquire_background_owner_lock():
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
            return True
        except FileExistsError:
            try:
                with open(lock_path, "r", encoding="utf-8") as f:
                    owner_pid = int(f.read().strip())
            except Exception:
                owner_pid = None
            if owner_pid == os.getpid():
                try:
                    _bg_owner_lock_fd = os.open(lock_path, os.O_RDWR)
                except Exception:
                    _bg_owner_lock_fd = None
                return True
            if owner_pid and _pid_is_running(owner_pid):
                return False
            try:
                os.remove(lock_path)
            except Exception:
                return False
        except Exception:
            return False
    return False


def _release_background_owner_lock():
    global _bg_owner_lock_fd
    if _bg_owner_lock_fd is None:
        return
    try:
        os.close(_bg_owner_lock_fd)
    except Exception:
        pass
    _bg_owner_lock_fd = None
    try:
        os.remove(BACKGROUND_LOCK_FILE)
    except Exception:
        pass


def _start_background_services_once():
    if not _acquire_background_owner_lock():
        return
    _start_background_fetcher()


atexit.register(_release_background_owner_lock)
_start_background_services_once()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=False)