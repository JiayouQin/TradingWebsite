"""Simulated trading engine — generates realistic market activity from live
price ticks and matches user orders against it.

Each tick (quote refresh) produces a set of market prints that represent real
trading activity at varied price levels. These prints drive two things:

  1. The "Live Trades" feed — a time & sales tape of current market activity.
  2. Order matching — open orders are filled against the print liquidity,
     walking through multiple price levels (not just a single lowest price).

Market orders fill immediately at the best available prices in the print tape.
Limit orders fill when print prices cross the limit. Partial fills occur
naturally when per-tick volume is insufficient to fill the full quantity.
"""
import threading
import random
from datetime import datetime, timezone
from models import db, User, Order, Position, Transaction

_engine_lock = threading.Lock()

# ─────────────────────────────────────────────────────────────────────────────
# Market Tape — rolling per-symbol buffer of recent market prints.
# Each print: {ts, symbol, price, quantity, side, created_at}
# ─────────────────────────────────────────────────────────────────────────────
_market_tape = {}
_MAX_TAPE_PER_SYMBOL = 500

# Track last cumulative day-volume per symbol to compute per-tick volume delta.
_last_volume = {}

# Average simulated trade size (shares per individual print).
_AVG_TRADE_SIZE = 200


def _generate_prints(symbol, price, volume_delta, tick_ts, day_low=None, day_high=None):
    """Generate realistic market trade prints for a single price tick.

    volume_delta — shares traded since the previous tick (0 if unknown).
    Returns a list of print dicts sorted by execution order.
    """
    if volume_delta is None or volume_delta <= 0:
        # Fallback: simulate reasonable market activity even without volume data.
        volume_delta = random.randint(500, 3000)

    # Price dispersion — how far individual prints stray from the tick price.
    # Use a meaningful fraction of the day's range, floored to a fraction of
    # the price, so prints vary by at least a few cents (tick-level movement).
    if day_low is not None and day_high is not None and day_high > day_low:
        dispersion = max((day_high - day_low) * 0.03, price * 0.0004)
    else:
        dispersion = max(price * 0.0004, 0.01)

    # Number of individual trades (prints) to generate this tick.
    num_trades = max(1, min(30, volume_delta // _AVG_TRADE_SIZE))

    prints = []
    prev_price = price
    remaining_vol = volume_delta

    for i in range(num_trades):
        # Each print trades at a slightly different price (Gaussian around tick).
        trade_price = round(max(0.01, price + random.gauss(0, dispersion)), 2)

        # Distribute volume across trades with realistic size variation.
        if i == num_trades - 1:
            trade_qty = max(1, remaining_vol)
        else:
            trade_qty = max(
                1,
                min(remaining_vol,
                    random.randint(_AVG_TRADE_SIZE // 2, _AVG_TRADE_SIZE * 3)),
            )
        remaining_vol -= trade_qty

        # Aggressor side: uptick → buyer-initiated, downtick → seller-initiated.
        if trade_price > prev_price:
            side = "BUY"
        elif trade_price < prev_price:
            side = "SELL"
        else:
            side = random.choice(["BUY", "SELL"])

        prints.append({
            "ts": tick_ts,
            "symbol": symbol,
            "price": trade_price,
            "quantity": trade_qty,
            "side": side,
            "created_at": datetime.fromtimestamp(tick_ts, tz=timezone.utc).isoformat(),
        })
        prev_price = trade_price

        if remaining_vol <= 0:
            break

    return prints


def _add_to_tape(symbol, prints):
    """Append prints to the rolling tape and trim to max size."""
    buf = _market_tape.setdefault(symbol, [])
    buf.extend(prints)
    if len(buf) > _MAX_TAPE_PER_SYMBOL:
        del buf[: len(buf) - _MAX_TAPE_PER_SYMBOL]


def get_recent_trades(limit=30):
    """Return recent market prints across all symbols (newest first).

    This feeds the 'Live Trades' widget — it shows current market activity
    (time & sales tape), NOT database orders.
    """
    all_prints = []
    for prints in _market_tape.values():
        all_prints.extend(prints[-50:])
    all_prints.sort(key=lambda p: p.get("ts", 0), reverse=True)
    return all_prints[:limit]


# ─────────────────────────────────────────────────────────────────────────────
# Order Matching
# ─────────────────────────────────────────────────────────────────────────────
def process_tick(symbol, price, tick_ts, volume=0, day_low=None, day_high=None):
    """Process a price tick: generate market prints and fill open orders.

    Called after each quote refresh for every tracked symbol. The generated
    prints represent the market activity for that tick — they are used both
    for the Live Trades display and for matching user orders at realistic,
    varied price levels (not just the lowest price).
    """
    with _engine_lock:
        # ── Compute per-tick volume delta ──
        prev_vol = _last_volume.get(symbol, 0)
        volume_delta = max(0, volume - prev_vol) if volume and volume > 0 else 0
        _last_volume[symbol] = volume

        # ── Generate market prints for this tick ──
        prints = _generate_prints(
            symbol, price, volume_delta, tick_ts, day_low, day_high,
        )
        if not prints:
            return
        _add_to_tape(symbol, prints)

        # ── Build liquidity pools from prints ──
        # BUY orders consume ask-side liquidity (sorted ascending = best ask first).
        # SELL orders consume bid-side liquidity (sorted descending = best bid first).
        # Separate copies so the two sides don't deplete each other.
        ask_pool = [{"price": p["price"], "quantity": p["quantity"]} for p in prints]
        bid_pool = [{"price": p["price"], "quantity": p["quantity"]} for p in prints]
        ask_pool.sort(key=lambda x: x["price"])
        bid_pool.sort(key=lambda x: -x["price"])

        # ── Match open orders against the liquidity (FIFO by creation time) ──
        orders = (
            Order.query.filter(
                Order.symbol == symbol,
                Order.status.in_(["OPEN", "PARTIAL"]),
            )
            .order_by(Order.created_at.asc())
            .all()
        )
        if not orders:
            return

        matched_any = False

        for order in orders:
            remaining = order.quantity - order.filled_quantity
            if remaining <= 0:
                continue

            if order.side == "BUY":
                # Walk asks from lowest price upward.
                for lvl in ask_pool:
                    if remaining <= 0:
                        break
                    if lvl["quantity"] <= 0:
                        continue
                    if order.order_type == "LIMIT" and lvl["price"] > order.limit_price:
                        break  # limit buy can't fill above the limit
                    fill_qty = min(remaining, lvl["quantity"])
                    _execute_fill(order, lvl["price"], fill_qty, tick_ts)
                    remaining -= fill_qty
                    lvl["quantity"] -= fill_qty
                    matched_any = True
            else:  # SELL
                # Walk bids from highest price downward.
                for lvl in bid_pool:
                    if remaining <= 0:
                        break
                    if lvl["quantity"] <= 0:
                        continue
                    if order.order_type == "LIMIT" and lvl["price"] < order.limit_price:
                        break  # limit sell can't fill below the limit
                    fill_qty = min(remaining, lvl["quantity"])
                    _execute_fill(order, lvl["price"], fill_qty, tick_ts)
                    remaining -= fill_qty
                    lvl["quantity"] -= fill_qty
                    matched_any = True

            # Update order status
            if order.filled_quantity >= order.quantity:
                order.status = "FILLED"
            elif order.filled_quantity > 0:
                order.status = "PARTIAL"

        if matched_any:
            db.session.commit()


def _execute_fill(order, price, quantity, tick_ts):
    """Execute a single fill — update order, position, cash, and record txn."""
    user = order.user
    total = price * quantity

    # Update order
    order.filled_quantity += quantity

    # Create transaction record
    txn = Transaction(
        user_id=user.id,
        order_id=order.id,
        symbol=order.symbol,
        side=order.side,
        quantity=quantity,
        price=price,
        total=total,
        tick_ts=tick_ts,
    )
    db.session.add(txn)

    # Update position and cash
    position = Position.query.filter_by(user_id=user.id, symbol=order.symbol).first()

    if order.side == "BUY":
        user.cash_balance -= total
        if position is None:
            position = Position(
                user_id=user.id,
                symbol=order.symbol,
                quantity=quantity,
                avg_cost=price,
            )
            db.session.add(position)
        else:
            new_qty = position.quantity + quantity
            position.avg_cost = (
                (position.avg_cost * position.quantity) + (price * quantity)
            ) / new_qty
            position.quantity = new_qty
    else:  # SELL
        user.cash_balance += total
        if position is not None:
            position.quantity -= quantity
            if position.quantity <= 0:
                position.quantity = 0
                position.avg_cost = 0.0


# ─────────────────────────────────────────────────────────────────────────────
# Order Management
# ─────────────────────────────────────────────────────────────────────────────
def create_order(user_id, symbol, side, order_type, quantity, limit_price=None):
    """Create a new order. Returns (success, order_or_error_message)."""
    symbol = symbol.strip().upper()
    side = side.upper()
    order_type = order_type.upper()

    if side not in ("BUY", "SELL"):
        return False, "Side must be BUY or SELL"
    if order_type not in ("MARKET", "LIMIT"):
        return False, "Order type must be MARKET or LIMIT"
    if quantity <= 0:
        return False, "Quantity must be positive"
    if order_type == "LIMIT" and (limit_price is None or limit_price <= 0):
        return False, "Limit orders require a positive limit price"

    user = User.query.get(user_id)
    if not user:
        return False, "User not found"

    # For SELL: check user has enough shares considering pending sell orders
    if side == "SELL":
        position = Position.query.filter_by(user_id=user_id, symbol=symbol).first()
        if not position or position.quantity <= 0:
            return False, f"Insufficient shares. You have 0 shares of {symbol}."
        pending_sells = Order.query.filter(
            Order.user_id == user_id,
            Order.symbol == symbol,
            Order.side == "SELL",
            Order.status.in_(["OPEN", "PARTIAL"]),
        ).all()
        pending_qty = sum((o.quantity - o.filled_quantity) for o in pending_sells)
        available = position.quantity - pending_qty
        if available <= 0:
            return False, (
                f"No available shares of {symbol} to sell. "
                f"All {position.quantity} shares are committed to pending sell orders."
            )
        if quantity > available:
            return False, (
                f"Insufficient shares. You have {available} sellable shares of "
                f"{symbol} (your position: {position.quantity}, already selling: {pending_qty})."
            )

    # For BUY: estimate cost and check cash (for limit, use limit price; for market, use last price)
    from app import _cache
    quote = _cache.get("quotes", {}).get(symbol, {})
    est_price = limit_price if order_type == "LIMIT" else quote.get("price", 0)

    if side == "BUY" and est_price > 0:
        est_cost = est_price * quantity
        if user.cash_balance < est_cost:
            return False, f"Insufficient cash. Need ~${est_cost:.2f}, have ${user.cash_balance:.2f}"

    order = Order(
        user_id=user_id,
        symbol=symbol,
        side=side,
        order_type=order_type,
        quantity=quantity,
        limit_price=limit_price,
        status="OPEN",
    )
    db.session.add(order)
    db.session.commit()
    return True, order


def cancel_order(user_id, order_id):
    """Cancel an open order."""
    order = Order.query.filter_by(id=order_id, user_id=user_id).first()
    if not order:
        return False, "Order not found"
    if order.status in ("FILLED", "CANCELLED"):
        return False, f"Cannot cancel order with status {order.status}"

    order.status = "CANCELLED"
    db.session.commit()
    return True, order