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