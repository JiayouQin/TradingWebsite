"""User authentication helpers using Flask sessions."""
import functools
from flask import session, jsonify, redirect, url_for, request
from models import db, User


def login_required_json(api_func):
    """Decorator for JSON API endpoints — returns 401 if not logged in."""
    @functools.wraps(api_func)
    def wrapper(*args, **kwargs):
        user_id = session.get("user_id")
        if not user_id:
            return jsonify({"error": "Authentication required"}), 401
        user = User.query.get(user_id)
        if not user:
            session.clear()
            return jsonify({"error": "Invalid session"}), 401
        request.current_user = user
        return api_func(*args, **kwargs)
    return wrapper


def _extract_api_key_from_request():
    """Extract API key from headers or query string.

    Supported forms:
      - X-API-Key: <key>
      - Authorization: Bearer <key>
      - Authorization: ApiKey <key>
      - ?api_key=<key>
    """
    header_key = (request.headers.get("X-API-Key") or "").strip()
    if header_key:
        return header_key

    auth_header = (request.headers.get("Authorization") or "").strip()
    if auth_header:
        lower = auth_header.lower()
        if lower.startswith("bearer "):
            return auth_header[7:].strip()
        if lower.startswith("apikey "):
            return auth_header[7:].strip()

    query_key = (request.args.get("api_key") or "").strip()
    if query_key:
        return query_key

    return ""


def api_key_required_json(api_func):
    """Decorator for API-key authenticated JSON endpoints."""
    @functools.wraps(api_func)
    def wrapper(*args, **kwargs):
        api_key = _extract_api_key_from_request()
        if not api_key:
            return jsonify({"success": False, "error": "API key required"}), 401

        user = User.query.filter_by(api_key=api_key).first()
        if not user:
            return jsonify({"success": False, "error": "Invalid API key"}), 401

        request.current_user = user
        return api_func(*args, **kwargs)
    return wrapper


def login_required(view_func):
    """Decorator for page routes — redirects to login page if not logged in."""
    @functools.wraps(view_func)
    def wrapper(*args, **kwargs):
        user_id = session.get("user_id")
        if not user_id:
            return redirect(url_for("login_page"))
        user = User.query.get(user_id)
        if not user:
            session.clear()
            return redirect(url_for("login_page"))
        request.current_user = user
        return view_func(*args, **kwargs)
    return wrapper


def get_current_user():
    """Return the current logged-in user, or None."""
    user_id = session.get("user_id")
    if not user_id:
        return None
    return User.query.get(user_id)


def authenticate_user(username_or_email, password):
    """Verify credentials and return user if valid."""
    user = User.query.filter(
        (User.username == username_or_email) | (User.email == username_or_email)
    ).first()
    if user and user.check_password(password):
        return user
    return None


def register_user(username, email, password):
    """Register a new user. Returns (success, user_or_error)."""
    if not username or len(username) < 3:
        return False, "Username must be at least 3 characters"
    if not email or "@" not in email:
        return False, "Valid email is required"
    if not password or len(password) < 6:
        return False, "Password must be at least 6 characters"

    existing = User.query.filter(
        (User.username == username) | (User.email == email)
    ).first()
    if existing:
        if existing.username == username:
            return False, "Username already taken"
        return False, "Email already registered"

    user = User(username=username, email=email)
    user.set_password(password)
    db.session.add(user)
    db.session.commit()
    return True, user