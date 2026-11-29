"""Work station service.

Each station owns its own SQLite database and:
  * pulls contiguous segments from the center while online,
  * issues individual serial numbers locally (works fully offline as long
    as local stock remains),
  * stops issuing once stock is exhausted,
  * returns an unused tail segment at shift handover, with the tail taken
    out of local service *before* contacting the center,
  * retries an unacknowledged return with the same request id after
    restart/reconnect, and keeps the tail suspended meanwhile.
"""
from __future__ import annotations

import os
import sqlite3

import requests
from flask import Flask, redirect, render_template, request, url_for

from common import connect, env, json_error, json_ok, new_id, utcnow

STATION_ID = env("STATION_ID")
CENTER_URL = os.environ.get("CENTER_URL", "")
DB_PATH = env("STATION_DB", f"/data/station_{STATION_ID.lower()}.db")
PULL_TIMEOUT = float(os.environ.get("PULL_TIMEOUT", "3"))

app = Flask(__name__)


# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
def init_db() -> None:
    conn = connect(DB_PATH)
    try:
        conn.executescript(
            """
            -- Segments held locally.
            CREATE TABLE IF NOT EXISTS segments (
                grant_id      TEXT PRIMARY KEY,
                start_no      INTEGER NOT NULL,
                end_no        INTEGER NOT NULL,
                next_no       INTEGER NOT NULL,  -- next serial available
                status        TEXT NOT NULL
                              CHECK (status IN ('active','exhausted',
                                                'return_pending','returned',
                                                'return_rejected')),
                source        TEXT NOT NULL,
                acquired_at   TEXT NOT NULL,
                returned_at   TEXT,
                return_req_id TEXT
            );

            CREATE TABLE IF NOT EXISTS serial_issues (
                serial_no   INTEGER PRIMARY KEY,
                grant_id    TEXT NOT NULL,
                issued_at   TEXT NOT NULL,
                synced      INTEGER NOT NULL DEFAULT 0
            );

            -- Pending outbound calls, retained across restarts so a retry is
            -- identical to the original attempt (same request_id).
            CREATE TABLE IF NOT EXISTS pending_calls (
                request_id  TEXT PRIMARY KEY,
                kind        TEXT NOT NULL CHECK (kind IN ('pull','return')),
                grant_id    TEXT,
                payload     TEXT NOT NULL,
                created_at  TEXT NOT NULL,
                last_error  TEXT
            );

            CREATE TABLE IF NOT EXISTS sim_flags (
                key   TEXT PRIMARY KEY,
                value INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO sim_flags(key, value) VALUES ('offline', 0)"
        )
    finally:
        conn.close()


def get_flag(conn: sqlite3.Connection, key: str) -> bool:
    row = conn.execute("SELECT value FROM sim_flags WHERE key=?", (key,)).fetchone()
    return bool(row and row["value"])


def is_offline(conn: sqlite3.Connection) -> bool:
    return get_flag(conn, "offline")


# --------------------------------------------------------------------------
# Center communication
# --------------------------------------------------------------------------
class CenterUnavailable(Exception):
    pass


def center_post(path: str, body: dict) -> dict:
    if not CENTER_URL:
        raise CenterUnavailable("CENTER_URL not configured")
    try:
        resp = requests.post(f"{CENTER_URL}{path}", json=body, timeout=PULL_TIMEOUT)
    except requests.RequestException as exc:
        raise CenterUnavailable(str(exc)) from exc
    try:
        data = resp.json()
    except ValueError as exc:
        raise CenterUnavailable(f"non-json response HTTP {resp.status_code}") from exc
    if resp.status_code != 200 or not data.get("ok"):
        # The center explicitly simulates a lost receipt with HTTP 502 after
        # committing. Treat every non-2xx as "unknown outcome", not as failure.
        raise CenterUnavailable(data.get("error", f"HTTP {resp.status_code}"))
    return data


def pull_segment() -> dict:
    """Ask the center for one segment; call only when online."""
    conn = connect(DB_PATH)
    try:
        request_id = new_id("pull")
        now = utcnow()
        conn.execute(
            "INSERT INTO pending_calls(request_id, kind, payload, created_at) "
            "VALUES (?, 'pull', ?, ?)",
            (request_id, f'{{"request_id":"{request_id}"}}', now),
        )
        body = {"request_id": request_id, "station_id": STATION_ID}
        try:
            data = center_post("/api/internal/segments", body)
        except CenterUnavailable as exc:
            # Keep the unconfirmed call for audit; a later pull uses a new
            # request id while this row stays with its last error.
            conn.execute("UPDATE pending_calls SET last_error=? WHERE request_id=?",
                         (str(exc), request_id))
            conn.close()
            raise

        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO segments(grant_id, start_no, end_no, next_no, status, "
            "source, acquired_at) VALUES (?,?,?,?,'active',?,?)",
            (data["grant_id"], data["start_no"], data["end_no"],
             data["start_no"], data.get("source", "fresh"), utcnow()),
        )
        conn.execute("DELETE FROM pending_calls WHERE request_id=?", (request_id,))
        conn.commit()
        return data
    finally:
        conn.close()


def sync_issued_numbers() -> tuple[int, str | None]:
    """Best-effort upload of locally issued numbers to the center ledger."""
    conn = connect(DB_PATH)
    try:
        rows = conn.execute(
            "SELECT serial_no, grant_id, issued_at FROM serial_issues "
            "WHERE synced=0 ORDER BY serial_no"
        ).fetchall()
        if not rows:
            return 0, None
        if is_offline(conn):
            return 0, "station offline"
    finally:
        conn.close()

    try:
        data = center_post(
            "/api/internal/issued",
            {
                "station_id": STATION_ID,
                "numbers": [dict(r) for r in rows],
            },
        )
    except CenterUnavailable as exc:
        return 0, str(exc)

    conn = connect(DB_PATH)
    try:
        # The center deduplicates by primary key, so mark everything sent;
        # duplicates were counted but not rejected.
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE serial_issues SET synced=1 WHERE synced=0")
        conn.commit()
    finally:
        conn.close()
    return len(rows) - data.get("duplicates", 0), None


# --------------------------------------------------------------------------
# Issuing serial numbers
# --------------------------------------------------------------------------
@app.post("/issue")
def issue_one():
    conn = connect(DB_PATH)
    try:
        if is_offline(conn):
            # Offline: only spend numbers already on the shelf.
            seg = conn.execute(
                "SELECT * FROM segments WHERE status='active' ORDER BY start_no "
                "LIMIT 1"
            ).fetchone()
            if seg is None:
                return json_error(
                    "offline and no local serial numbers left; issuing stopped", 409
                )
            return _consume(conn, seg)

        # Online: use current active segment, pull a new one when exhausted.
        seg = conn.execute(
            "SELECT * FROM segments WHERE status='active' ORDER BY start_no LIMIT 1"
        ).fetchone()
        if seg is None:
            if not _ensure_stock(conn):
                return json_error(
                    "cannot reach center and no local serial numbers left", 503
                )
            seg = conn.execute(
                "SELECT * FROM segments WHERE status='active' ORDER BY start_no "
                "LIMIT 1"
            ).fetchone()
            if seg is None:  # defensive; pull should have created one
                return json_error("no serial numbers available after pull", 503)
        return _consume(conn, seg)
    finally:
        conn.close()


def _ensure_stock(conn: sqlite3.Connection) -> bool:
    """Pull a segment when none is active. Returns False if the center is down."""
    if conn.execute(
        "SELECT 1 FROM segments WHERE status='active' LIMIT 1"
    ).fetchone():
        return True
    try:
        # pull_segment manages its own short-lived connection.
        pull_segment()
    except CenterUnavailable:
        return False
    return True


def _consume(conn: sqlite3.Connection, seg: sqlite3.Row):
    conn.execute("BEGIN IMMEDIATE")
    serial_no = seg["next_no"]
    now = utcnow()
    conn.execute(
        "INSERT INTO serial_issues(serial_no, grant_id, issued_at) VALUES (?,?,?)",
        (serial_no, seg["grant_id"], now),
    )
    if serial_no >= seg["end_no"]:
        conn.execute(
            "UPDATE segments SET next_no=?, status='exhausted' WHERE grant_id=?",
            (serial_no + 1, seg["grant_id"]),
        )
    else:
        conn.execute(
            "UPDATE segments SET next_no=? WHERE grant_id=?",
            (serial_no + 1, seg["grant_id"]),
        )
    conn.commit()
    return json_ok({"serial_no": serial_no, "grant_id": seg["grant_id"],
                    "issued_at": now})


@app.post("/pull")
def manual_pull():
    conn = connect(DB_PATH)
    offline = is_offline(conn)
    conn.close()
    if offline:
        return json_error("station is simulated offline", 409)
    try:
        data = pull_segment()
    except CenterUnavailable as exc:
        return json_error(f"center unreachable: {exc}", 503)
    return redirect(url_for("dashboard")) if not request.is_json else json_ok(data)


# --------------------------------------------------------------------------
# Tail return at shift handover
# --------------------------------------------------------------------------
@app.post("/return-tail")
def return_tail():
    """Stop issuing the active tail locally, then ask the center to recycle it."""
    conn = connect(DB_PATH)
    try:
        seg = conn.execute(
            "SELECT * FROM segments WHERE status='active' ORDER BY start_no LIMIT 1"
        ).fetchone()
        if seg is None:
            pending = conn.execute(
                "SELECT * FROM pending_calls WHERE kind='return'"
            ).fetchall()
            if pending:
                return json_error("a tail return is already pending; retry it", 409)
            return json_error("no active segment with unused numbers to return", 409)

        if seg["next_no"] > seg["end_no"]:
            return json_error("active segment has no unused numbers", 409)

        tail_start = seg["next_no"]
        tail_end = seg["end_no"]
        request_id = new_id("ret")
        now = utcnow()

        # Step 1: suspend the tail locally BEFORE any network call. No serial
        # in [tail_start, tail_end] can be issued from this moment on.
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE segments SET status='return_pending', return_req_id=? "
            "WHERE grant_id=?",
            (request_id, seg["grant_id"]),
        )
        import json as _json
        payload = _json.dumps(
            {
                "request_id": request_id,
                "station_id": STATION_ID,
                "grant_id": seg["grant_id"],
                "start_no": tail_start,
                "end_no": tail_end,
            }
        )
        conn.execute(
            "INSERT INTO pending_calls(request_id, kind, grant_id, payload, "
            "created_at) VALUES (?, 'return', ?, ?, ?)",
            (request_id, seg["grant_id"], payload, now),
        )
        conn.commit()
        grant_id = seg["grant_id"]
    finally:
        conn.close()

    # Step 2: contact the center. Offline or lost receipt leaves the call
    # pending; the tail stays suspended and the station cannot issue it.
    error = _attempt_return(request_id, grant_id)
    if error:
        return json_error(
            f"tail suspended locally; center not confirmed ({error}). "
            "Retry after reconnect - the same request will be replayed.",
            503,
        )
    return redirect(url_for("dashboard")) if not request.is_json else json_ok(
        {"returned": True, "request_id": request_id}
    )


def _attempt_return(request_id: str, grant_id: str) -> str | None:
    """One attempt of a pending return. Returns an error string or None."""
    conn = connect(DB_PATH)
    try:
        if is_offline(conn):
            return "station offline"
        row = conn.execute(
            "SELECT payload FROM pending_calls WHERE request_id=?", (request_id,)
        ).fetchone()
        if row is None:
            return None
        import json as _json
        body = _json.loads(row["payload"])
    finally:
        conn.close()

    try:
        data = center_post("/api/internal/returns", body)
    except CenterUnavailable as exc:
        conn = connect(DB_PATH)
        conn.execute(
            "UPDATE pending_calls SET last_error=? WHERE request_id=?",
            (str(exc), request_id),
        )
        conn.close()
        return str(exc)

    # Acknowledged (including an idempotent replay).
    conn = connect(DB_PATH)
    try:
        conn.execute("BEGIN IMMEDIATE")
        disposition = data.get("disposition", "recycled_available")
        new_status = "returned" if disposition == "recycled_available" \
            else "return_rejected"
        conn.execute(
            "UPDATE segments SET status=?, returned_at=? WHERE grant_id=?",
            (new_status, utcnow(), grant_id),
        )
        conn.execute("DELETE FROM pending_calls WHERE request_id=?", (request_id,))
        conn.commit()
    finally:
        conn.close()
    return None


@app.post("/sync")
def manual_sync():
    synced, error = sync_issued_numbers()
    if error:
        return json_error(f"sync incomplete: {error}", 503)
    if request.is_json:
        return json_ok({"synced": synced})
    return redirect(url_for("dashboard"))


@app.post("/retry-returns")
def retry_returns():
    """Reconnect action: replay every pending return with its original request."""
    conn = connect(DB_PATH)
    if is_offline(conn):
        return json_error("station is still simulated offline", 409)
    pending = conn.execute(
        "SELECT request_id, grant_id FROM pending_calls WHERE kind='return' "
        "ORDER BY created_at"
    ).fetchall()
    conn.close()
    results = []
    for row in pending:
        err = _attempt_return(row["request_id"], row["grant_id"])
        results.append({"request_id": row["request_id"], "error": err})
    if request.is_json:
        return json_ok({"results": results})
    return redirect(url_for("dashboard"))


# --------------------------------------------------------------------------
# Simulation controls / views
# --------------------------------------------------------------------------
@app.post("/sim/offline/<int:on>")
def sim_offline(on: int):
    conn = connect(DB_PATH)
    conn.execute("UPDATE sim_flags SET value=? WHERE key='offline'",
                 (1 if on else 0,))
    conn.close()
    if not on:
        # Coming back online: replay pending returns first, then push issued
        # numbers up to the center.
        conn = connect(DB_PATH)
        pending = conn.execute(
            "SELECT request_id, grant_id FROM pending_calls WHERE kind='return'"
        ).fetchall()
        conn.close()
        for row in pending:
            _attempt_return(row["request_id"], row["grant_id"])
        sync_issued_numbers()
    return redirect(url_for("dashboard"))


@app.get("/api/overview")
def api_overview():
    conn = connect(DB_PATH)
    try:
        segments = [dict(r) for r in conn.execute(
            "SELECT * FROM segments ORDER BY acquired_at, start_no").fetchall()]
        issued = [dict(r) for r in conn.execute(
            "SELECT * FROM serial_issues ORDER BY serial_no").fetchall()]
        pending = [dict(r) for r in conn.execute(
            "SELECT * FROM pending_calls ORDER BY created_at").fetchall()]
        offline = is_offline(conn)
        active = conn.execute(
            "SELECT * FROM segments WHERE status='active'"
        ).fetchall()
        stock = sum(r["end_no"] - r["next_no"] + 1 for r in active)
    finally:
        conn.close()
    return json_ok({
        "station_id": STATION_ID,
        "offline": offline,
        "local_stock": stock,
        "segments": segments,
        "issued": issued,
        "pending_calls": pending,
    })


@app.get("/")
def dashboard():
    conn = connect(DB_PATH)
    try:
        segments = conn.execute(
            "SELECT * FROM segments ORDER BY acquired_at, start_no"
        ).fetchall()
        issued = conn.execute(
            "SELECT * FROM serial_issues ORDER BY serial_no DESC LIMIT 100"
        ).fetchall()
        pending = conn.execute(
            "SELECT * FROM pending_calls ORDER BY created_at"
        ).fetchall()
        offline = is_offline(conn)
        active = conn.execute(
            "SELECT * FROM segments WHERE status='active'"
        ).fetchall()
        stock = sum(r["end_no"] - r["next_no"] + 1 for r in active)
    finally:
        conn.close()
    return render_template(
        "station.html",
        station_id=STATION_ID,
        segments=segments,
        issued=issued,
        pending=pending,
        offline=offline,
        stock=stock,
    )


@app.get("/healthz")
def healthz():
    return json_ok({"service": "station", "station_id": STATION_ID})


init_db()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
