"""Simulated trading engine — matches orders against incoming price ticks.

Market orders execute at the tick price immediately (with partial fills if
insufficient counter-orders exist in the market depth). Limit orders execute
when the tick price crosses the limit. All fills are processed after each
tick completes.
"""
import threading
from datetime import datetime, timezone
from models import db, User, Order, Position, Transaction

_engine_lock = threading.Lock()

# Simulated market depth per symbol — represents the aggregate order book
# from other market participants (not our users).
# Format: {symbol: {"bids": [[price, qty], ...], "asks": [[price, qty], ...]}}
_market_depth = {}

# Total available shares for market simulation per tick.
_MAX_MARKET_DEPTH_SHARES = 5000


def _ensure_depth(symbol):
    """Ensure market depth exists for a symbol."""
    if symbol not in _market_depth:
        _market_depth[symbol] = {"bids": [], "asks": []}


def _update_depth_from_tick(symbol, price, volume):
    """Update simulated market depth from an incoming tick."""
    _ensure_depth(symbol)
    depth = _market_depth[symbol]

    # Generate simulated orders around the tick price
    # Asks (sellers) slightly above, Bids (buyers) slightly below
    spread = max(price * 0.0005, 0.01)

    # Limit total depth size
    if len(depth["asks"]) > 20:
        depth["asks"] = depth["asks"][-20:]
    if len(depth["bids"]) > 20:
        depth["bids"] = depth["bids"][-20:]

    # Add new simulated orders at the tick
    ask_qty = max(1, min(_MAX_MARKET_DEPTH_SHARES, int(volume * 0.3)) if volume > 0 else 100)
    bid_qty = max(1, min(_MAX_MARKET_DEPTH_SHARES, int(volume * 0.3)) if volume > 0 else 100)

    depth["asks"].append([round(price + spread, 2), ask_qty])
    depth["bids"].append([round(price - spread, 2), bid_qty])

    # Sort asks ascending (best ask first), bids descending (best bid first)
    depth["asks"].sort(key=lambda x: x[0])
    depth["bids"].sort(key=lambda x: -x[0])


def _available_market_volume(symbol, side):
    """Return available volume from simulated market depth for a given side."""
    _ensure_depth(symbol)
    depth = _market_depth[symbol]

    if side == "BUY":
        # Buyer needs asks (sellers)
        return sum(qty for _, qty in depth["asks"])
    else:
        # Seller needs bids (buyers)
        return sum(qty for _, qty in depth["bids"])


def _consume_market_depth(symbol, side, quantity, max_price=None):
    """Consume volume from market depth. Returns list of (price, qty) fills.

    For BUY: consumes asks (sellers), optionally limited by max_price (limit order).
    For SELL: consumes bids (buyers), optionally limited by min_price.
    """
    _ensure_depth(symbol)
    depth = _market_depth[symbol]
    fills = []
    remaining = quantity

    if side == "BUY":
        book = depth["asks"]  # sorted ascending
        for i, (price, qty) in enumerate(book):
            if remaining <= 0:
                break
            if max_price is not None and price > max_price:
                break  # limit order can't fill at this price
            fill_qty = min(remaining, qty)
            fills.append((price, fill_qty))
            remaining -= fill_qty
            book[i] = [price, qty - fill_qty]
    else:
        book = depth["bids"]  # sorted descending
        min_price = max_price  # for SELL, max_price acts as min_price threshold
        for i, (price, qty) in enumerate(book):
            if remaining <= 0:
                break
            if min_price is not None and price < min_price:
                break  # limit sell can't fill below limit
            fill_qty = min(remaining, qty)
            fills.append((price, fill_qty))
            remaining -= fill_qty
            book[i] = [price, qty - fill_qty]

    # Clean up zero-qty entries
    depth["asks"] = [[p, q] for p, q in depth["asks"] if q > 0]
    depth["bids"] = [[p, q] for p, q in depth["bids"] if q > 0]

    return fills


def process_tick(symbol, price, tick_ts):
    """Process all open orders for a symbol against a new price tick.

    Called after each websocket tick/aggregate completes.
    """
    with _engine_lock:
        # Update simulated market depth
        _update_depth_from_tick(symbol, price, 0)

        # Find all OPEN or PARTIAL orders for this symbol
        orders = Order.query.filter(
            Order.symbol == symbol,
            Order.status.in_(["OPEN", "PARTIAL"]),
        ).order_by(Order.created_at.asc()).all()

        if not orders:
            return  # no orders to process

        matched_any = False

        for order in orders:
            remaining = order.quantity - order.filled_quantity
            if remaining <= 0:
                continue

            if order.order_type == "MARKET":
                # Market order: fill at current tick price, limited by market depth
                avail = _available_market_volume(symbol, order.side)
                if avail <= 0:
                    continue  # no corresponding market orders to match against

                fill_qty = min(remaining, avail)
                fills = _consume_market_depth(symbol, order.side, fill_qty)

                for fill_price, fill_qty in fills:
                    _execute_fill(order, fill_price, fill_qty, tick_ts)
                    matched_any = True

            elif order.order_type == "LIMIT":
                # Limit order: only fill if tick crosses limit price
                if order.side == "BUY" and price <= order.limit_price:
                    avail = _available_market_volume(symbol, "BUY")
                    if avail <= 0:
                        continue
                    fill_qty = min(remaining, avail)
                    # Only fill up to limit price
                    fills = _consume_market_depth(symbol, "BUY", fill_qty, max_price=order.limit_price)
                    for fill_price, fill_qty in fills:
                        _execute_fill(order, fill_price, fill_qty, tick_ts)
                        matched_any = True

                elif order.side == "SELL" and price >= order.limit_price:
                    avail = _available_market_volume(symbol, "SELL")
                    if avail <= 0:
                        continue
                    fill_qty = min(remaining, avail)
                    fills = _consume_market_depth(symbol, "SELL", fill_qty, max_price=order.limit_price)
                    for fill_price, fill_qty in fills:
                        _execute_fill(order, fill_price, fill_qty, tick_ts)
                        matched_any = True

            # Update order status
            if order.filled_quantity >= order.quantity:
                order.status = "FILLED"
            elif order.filled_quantity > 0:
                order.status = "PARTIAL"

        if matched_any:
            db.session.commit()


def _execute_fill(order, price, quantity, tick_ts):
    """Execute a single fill for an order — update position, balance, transaction."""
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
            position.avg_cost = ((position.avg_cost * position.quantity) + (price * quantity)) / new_qty
            position.quantity = new_qty
    else:  # SELL
        user.cash_balance += total
        if position is not None:
            position.quantity -= quantity
            if position.quantity <= 0:
                position.quantity = 0
                position.avg_cost = 0.0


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

    # For SELL: check user has enough shares
    if side == "SELL":
        position = Position.query.filter_by(user_id=user_id, symbol=symbol).first()
        if not position or position.quantity < quantity:
            current_qty = position.quantity if position else 0
            return False, f"Insufficient shares. You have {current_qty} shares of {symbol}."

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