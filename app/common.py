"""Shared helpers for the serial-number issuing system.

Three independent Flask processes (one issuing center, two work stations)
each own a separate SQLite database file. Nothing here implies shared
storage across processes.
"""
from __future__ import annotations

import os
import sqlite3
import uuid
from datetime import datetime, timezone


def env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"required environment variable {name} is not set")
    return value


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def connect(db_path: str) -> sqlite3.Connection:
    """Open a SQLite connection tuned for small concurrent web services."""
    conn = sqlite3.connect(db_path, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    # WAL allows readers while a short write transaction is open.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def json_error(message: str, status: int = 400):
    from flask import jsonify
    response = jsonify({"ok": False, "error": message})
    response.status_code = status
    return response


def json_ok(payload: dict | None = None, status: int = 200):
    from flask import jsonify
    body = {"ok": True}
    if payload:
        body.update(payload)
    response = jsonify(body)
    response.status_code = status
    return response
