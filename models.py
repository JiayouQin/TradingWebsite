"""Database models for user accounts, API keys, and simulated trading."""
import os
import uuid
import secrets
from datetime import datetime, timezone
from flask_sqlalchemy import SQLAlchemy
from werkzeug.security import generate_password_hash, check_password_hash

db = SQLAlchemy()


def _utc_now():
    return datetime.now(timezone.utc)


def _gen_api_key():
    """Generate a unique API key for a user."""
    return f"sk_live_{secrets.token_hex(24)}"


class User(db.Model):
    __tablename__ = "users"

    id = db.Column(db.Integer, primary_key=True)
    username = db.Column(db.String(80), unique=True, nullable=False, index=True)
    email = db.Column(db.String(255), unique=True, nullable=False, index=True)
    password_hash = db.Column(db.String(255), nullable=False)
    api_key = db.Column(db.String(80), unique=True, nullable=False, index=True, default=_gen_api_key)
    cash_balance = db.Column(db.Float, nullable=False, default=20000.0)  # $20k starting paper money
    created_at = db.Column(db.DateTime, default=_utc_now)
    updated_at = db.Column(db.DateTime, default=_utc_now, onupdate=_utc_now)

    orders = db.relationship("Order", backref="user", lazy=True, cascade="all, delete-orphan")
    positions = db.relationship("Position", backref="user", lazy=True, cascade="all, delete-orphan")
    transactions = db.relationship("Transaction", backref="user", lazy=True, cascade="all, delete-orphan")

    def set_password(self, password):
        self.password_hash = generate_password_hash(password)

    def check_password(self, password):
        return check_password_hash(self.password_hash, password)

    def to_dict(self):
        return {
            "id": self.id,
            "username": self.username,
            "email": self.email,
            "api_key": self.api_key,
            "cash_balance": round(self.cash_balance, 2),
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


class Order(db.Model):
    __tablename__ = "orders"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("users.id"), nullable=False, index=True)
    symbol = db.Column(db.String(10), nullable=False, index=True)
    side = db.Column(db.String(4), nullable=False)  # 'BUY' or 'SELL'
    order_type = db.Column(db.String(10), nullable=False)  # 'MARKET' or 'LIMIT'
    quantity = db.Column(db.Integer, nullable=False)
    filled_quantity = db.Column(db.Integer, nullable=False, default=0)
    limit_price = db.Column(db.Float, nullable=True)  # only for LIMIT orders
    status = db.Column(db.String(20), nullable=False, default="OPEN")  # OPEN, PARTIAL, FILLED, CANCELLED
    created_at = db.Column(db.DateTime, default=_utc_now, index=True)
    updated_at = db.Column(db.DateTime, default=_utc_now, onupdate=_utc_now)

    transactions = db.relationship("Transaction", backref="order", lazy=True)

    def to_dict(self):
        return {
            "id": self.id,
            "user_id": self.user_id,
            "symbol": self.symbol,
            "side": self.side,
            "order_type": self.order_type,
            "quantity": self.quantity,
            "filled_quantity": self.filled_quantity,
            "remaining_quantity": max(0, self.quantity - self.filled_quantity),
            "limit_price": self.limit_price,
            "status": self.status,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }


class Position(db.Model):
    __tablename__ = "positions"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("users.id"), nullable=False, index=True)
    symbol = db.Column(db.String(10), nullable=False, index=True)
    quantity = db.Column(db.Integer, nullable=False, default=0)
    avg_cost = db.Column(db.Float, nullable=False, default=0.0)
    updated_at = db.Column(db.DateTime, default=_utc_now, onupdate=_utc_now)

    __table_args__ = (db.UniqueConstraint("user_id", "symbol", name="uq_user_symbol"),)

    def to_dict(self):
        return {
            "id": self.id,
            "user_id": self.user_id,
            "symbol": self.symbol,
            "quantity": self.quantity,
            "avg_cost": round(self.avg_cost, 4),
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }


class Transaction(db.Model):
    __tablename__ = "transactions"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("users.id"), nullable=False, index=True)
    order_id = db.Column(db.Integer, db.ForeignKey("orders.id"), nullable=True, index=True)
    symbol = db.Column(db.String(10), nullable=False, index=True)
    side = db.Column(db.String(4), nullable=False)  # 'BUY' or 'SELL'
    quantity = db.Column(db.Integer, nullable=False)
    price = db.Column(db.Float, nullable=False)
    total = db.Column(db.Float, nullable=False)
    tick_ts = db.Column(db.Float, nullable=True)  # tick that triggered this fill
    created_at = db.Column(db.DateTime, default=_utc_now, index=True)

    def to_dict(self):
        return {
            "id": self.id,
            "user_id": self.user_id,
            "order_id": self.order_id,
            "symbol": self.symbol,
            "side": self.side,
            "quantity": self.quantity,
            "price": round(self.price, 4),
            "total": round(self.total, 2),
            "tick_ts": self.tick_ts,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


class CashTransfer(db.Model):
    __tablename__ = "cash_transfers"

    id = db.Column(db.Integer, primary_key=True)
    sender_id = db.Column(db.Integer, db.ForeignKey("users.id"), nullable=False, index=True)
    receiver_id = db.Column(db.Integer, db.ForeignKey("users.id"), nullable=False, index=True)
    amount = db.Column(db.Float, nullable=False)
    note = db.Column(db.String(255), nullable=True)
    created_at = db.Column(db.DateTime, default=_utc_now, index=True)

    def to_dict(self):
        return {
            "id": self.id,
            "sender_id": self.sender_id,
            "receiver_id": self.receiver_id,
            "amount": round(self.amount, 2),
            "note": self.note,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


class BalanceSnapshot(db.Model):
    """Periodic snapshot of a user's cash balance + portfolio value for charting."""
    __tablename__ = "balance_snapshots"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("users.id"), nullable=False, index=True)
    cash_balance = db.Column(db.Float, nullable=False)
    portfolio_value = db.Column(db.Float, nullable=False, default=0.0)
    total_value = db.Column(db.Float, nullable=False)
    created_at = db.Column(db.DateTime, default=_utc_now, index=True)

    user = db.relationship("User", backref=db.backref("balance_snapshots", lazy=True, cascade="all, delete-orphan"))

    def to_dict(self):
        return {
            "id": self.id,
            "user_id": self.user_id,
            "cash_balance": round(self.cash_balance, 2),
            "portfolio_value": round(self.portfolio_value, 2),
            "total_value": round(self.total_value, 2),
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }