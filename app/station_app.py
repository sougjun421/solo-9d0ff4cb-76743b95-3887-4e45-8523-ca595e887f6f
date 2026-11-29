"""Work station service.

Each station owns its own SQLite database and:
  * pulls contiguous segments from the center while online,
  * PRE-PULLS the next segment in the background once only one local number
    remains, so the receipt wait overlaps with issuing that last number,
  * keeps exactly ONE unfinished pull transaction: manual pulls, the
    automatic pull when stock runs out, and reconnects all continue the
    same request_id instead of opening a new one,
  * finishes the current segment before a pre-pulled one, even when the
    pre-pulled segment is a recycled range with smaller numbers,
  * stores every grant at most once (idempotent by grant_id); a receipt
    that arrives while the station is offline is shelved as 'held' and only
    becomes issuable after reconnect,
  * issues individual serial numbers locally (works fully offline as long
    as local stock remains),
  * stops issuing once stock is exhausted,
  * returns an unused tail segment at shift handover, with the tail taken
    out of local service *before* contacting the center,
  * retries unacknowledged pulls/returns with the same request id after
    restart/reconnect, keeping tails suspended meanwhile.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading

import requests
from flask import Flask, redirect, render_template, request, url_for

from common import connect, env, json_error, json_ok, new_id, utcnow

STATION_ID = env("STATION_ID")
CENTER_URL = os.environ.get("CENTER_URL", "")
DB_PATH = env("STATION_DB", f"/data/station_{STATION_ID.lower()}.db")
PULL_TIMEOUT = float(os.environ.get("PULL_TIMEOUT", "3"))

app = Flask(__name__)

# Serializes every segment-pull trigger (background pre-pull, manual pull,
# automatic pull on exhaustion, reconnect resume) so that at most one pull
# transaction is driven at a time and every trigger continues the same one.
PULL_LOCK = threading.Lock()

SEGMENTS_DDL = """
            CREATE TABLE IF NOT EXISTS segments (
                grant_id      TEXT PRIMARY KEY,
                start_no      INTEGER NOT NULL,
                end_no        INTEGER NOT NULL,
                next_no       INTEGER NOT NULL,  -- next serial available
                status        TEXT NOT NULL
                              CHECK (status IN ('active','held','exhausted',
                                                'return_pending','returned',
                                                'return_rejected')),
                source        TEXT NOT NULL,
                acquired_at   TEXT NOT NULL,
                returned_at   TEXT,
                return_req_id TEXT,
                pull_req_id   TEXT  -- pull request that delivered this grant
            );
"""


# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
def init_db() -> None:
    conn = connect(DB_PATH)
    try:
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' "
            "AND name='segments'"
        ).fetchone()
        if row and "'held'" not in row["sql"]:
            # Upgrade pre-prefetch databases: rebuild segments with the new
            # status set ('held') and the pull_req_id column, preserving the
            # original acquisition order (rowid).
            conn.execute("ALTER TABLE segments RENAME TO segments_old")
            conn.executescript(SEGMENTS_DDL)
            conn.execute(
                "INSERT INTO segments(grant_id, start_no, end_no, next_no, "
                "status, source, acquired_at, returned_at, return_req_id) "
                "SELECT grant_id, start_no, end_no, next_no, status, source, "
                "acquired_at, returned_at, return_req_id FROM segments_old "
                "ORDER BY rowid"
            )
            conn.execute("DROP TABLE segments_old")
        conn.executescript(
            SEGMENTS_DDL
            + """
            CREATE TABLE IF NOT EXISTS serial_issues (
                serial_no   INTEGER PRIMARY KEY,
                grant_id    TEXT NOT NULL,
                issued_at   TEXT NOT NULL,
                synced      INTEGER NOT NULL DEFAULT 0
            );

            -- Pending outbound calls, retained across restarts so a retry is
            -- identical to the original attempt (same request_id). At most
            -- one 'pull' row exists at any time: it IS the single
            -- segment-request transaction every trigger continues.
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


def _stock(conn: sqlite3.Connection, status: str = "active") -> int:
    row = conn.execute(
        "SELECT COALESCE(SUM(end_no - next_no + 1), 0) AS s "
        "FROM segments WHERE status=?",
        (status,),
    ).fetchone()
    return row["s"]


def _current_segment(conn: sqlite3.Connection) -> sqlite3.Row | None:
    """The segment being issued from: the OLDEST acquired active one.

    Acquisition order (rowid), not numeric order: a pre-pulled recycled
    segment with smaller numbers waits until the current segment is done.
    """
    return conn.execute(
        "SELECT * FROM segments WHERE status='active' ORDER BY rowid LIMIT 1"
    ).fetchone()


def _pending_pull(conn: sqlite3.Connection) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM pending_calls WHERE kind='pull' "
        "ORDER BY created_at LIMIT 1"
    ).fetchone()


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


# --------------------------------------------------------------------------
# Segment pulling: one transaction, continued by every trigger
# --------------------------------------------------------------------------
def _pull_locked(continue_request_id: str | None = None):
    """Drive the single pending pull (or open a new one). Caller holds
    PULL_LOCK. Returns (result_dict, error_string_or_None)."""
    conn = connect(DB_PATH)
    try:
        row = _pending_pull(conn)
        if row is None and continue_request_id:
            # The transaction we meant to continue finished while we waited
            # for the lock: report the grant it stored instead of pulling
            # a second segment.
            seg = conn.execute(
                "SELECT * FROM segments WHERE pull_req_id=?",
                (continue_request_id,),
            ).fetchone()
            if seg is not None:
                return {
                    "grant_id": seg["grant_id"],
                    "start_no": seg["start_no"],
                    "end_no": seg["end_no"],
                    "source": seg["source"],
                    "continued": True,
                }, None
        if row is None:
            request_id = new_id("pull")
            body = {"request_id": request_id, "station_id": STATION_ID}
            conn.execute(
                "INSERT INTO pending_calls(request_id, kind, payload, "
                "created_at) VALUES (?, 'pull', ?, ?)",
                (request_id, json.dumps(body), utcnow()),
            )
        else:
            # Continue the original transaction: identical request_id and
            # payload, so the center replays the same grant and the same
            # authorization is stored locally at most once.
            request_id = row["request_id"]
            body = json.loads(row["payload"])
    finally:
        conn.close()

    try:
        data = center_post("/api/internal/segments", body)
    except CenterUnavailable as exc:
        # Keep the unconfirmed call on disk; the next trigger (manual pull,
        # exhaustion, reconnect, even after a restart) resumes this very
        # request instead of starting a new one.
        conn = connect(DB_PATH)
        try:
            conn.execute(
                "UPDATE pending_calls SET last_error=? WHERE request_id=?",
                (str(exc), request_id),
            )
        finally:
            conn.close()
        return None, str(exc)

    conn = connect(DB_PATH)
    try:
        # A receipt that arrives after the station went offline must not
        # become issuable: shelve it as 'held' until reconnect.
        status = "held" if is_offline(conn) else "active"
        conn.execute("BEGIN IMMEDIATE")
        # INSERT OR IGNORE by grant_id: the same authorization is stored
        # once no matter how many times its receipt is replayed.
        conn.execute(
            "INSERT OR IGNORE INTO segments(grant_id, start_no, end_no, "
            "next_no, status, source, acquired_at, pull_req_id) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (
                data["grant_id"],
                data["start_no"],
                data["end_no"],
                data["start_no"],
                status,
                data.get("source", "fresh"),
                utcnow(),
                request_id,
            ),
        )
        conn.execute("DELETE FROM pending_calls WHERE request_id=?", (request_id,))
        conn.commit()
    finally:
        conn.close()
    return data, None


def _ensure_stock() -> bool:
    """Automatic pull when local stock ran out. Joins the pending pull
    transaction (waits for an in-flight pre-pull receipt) instead of
    opening a second request. Returns False if the center is unreachable."""
    with PULL_LOCK:
        conn = connect(DB_PATH)
        try:
            if conn.execute(
                "SELECT 1 FROM segments WHERE status='active' LIMIT 1"
            ).fetchone():
                return True
        finally:
            conn.close()
        data, _ = _pull_locked()
        return data is not None


def _maybe_prefetch(conn: sqlite3.Connection) -> None:
    """Online and down to the last local number: pre-pull the next segment
    in a background thread, so waiting for the receipt overlaps with
    issuing the remaining number."""
    if is_offline(conn):
        return
    if _stock(conn) != 1:
        return
    if _pending_pull(conn) is not None:
        return  # a pull transaction is already on file; triggers continue it
    if PULL_LOCK.locked():
        return  # a pull attempt is in flight right now
    threading.Thread(target=_prefetch_worker, daemon=True).start()


def _prefetch_worker() -> None:
    with PULL_LOCK:
        conn = connect(DB_PATH)
        try:
            if is_offline(conn):
                return
            if _stock(conn) > 1:
                return  # someone else replenished meanwhile
        finally:
            conn.close()
        _pull_locked()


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
        offline = is_offline(conn)
        seg = _current_segment(conn)
        if seg is None:
            if offline:
                # Offline: only numbers already on the shelf may be spent.
                return json_error(
                    "offline and no local serial numbers left; issuing stopped",
                    409,
                )
            # Online but empty: continue the pending pull transaction (a
            # pre-pull may be in flight) rather than opening a new one.
            if not _ensure_stock():
                return json_error(
                    "cannot reach center and no local serial numbers left", 503
                )
            seg = _current_segment(conn)
            if seg is None:  # defensive; pull should have created one
                return json_error("no serial numbers available after pull", 503)
        response = _consume(conn, seg)
        if not offline:
            _maybe_prefetch(conn)
        return response
    finally:
        conn.close()


def _consume(conn: sqlite3.Connection, seg: sqlite3.Row):
    conn.execute("BEGIN IMMEDIATE")
    # Re-read inside the write transaction so concurrent issues serialize.
    fresh = conn.execute(
        "SELECT * FROM segments WHERE grant_id=?", (seg["grant_id"],)
    ).fetchone()
    if fresh is None or fresh["status"] != "active":
        conn.rollback()
        return json_error("segment changed while issuing; please retry", 409)
    serial_no = fresh["next_no"]
    now = utcnow()
    conn.execute(
        "INSERT INTO serial_issues(serial_no, grant_id, issued_at) VALUES (?,?,?)",
        (serial_no, fresh["grant_id"], now),
    )
    if serial_no >= fresh["end_no"]:
        conn.execute(
            "UPDATE segments SET next_no=?, status='exhausted' WHERE grant_id=?",
            (serial_no + 1, fresh["grant_id"]),
        )
    else:
        conn.execute(
            "UPDATE segments SET next_no=? WHERE grant_id=?",
            (serial_no + 1, fresh["grant_id"]),
        )
    conn.commit()
    return json_ok({"serial_no": serial_no, "grant_id": fresh["grant_id"],
                    "issued_at": now})


@app.post("/pull")
def manual_pull():
    conn = connect(DB_PATH)
    try:
        if is_offline(conn):
            return json_error("station is simulated offline", 409)
        pending = _pending_pull(conn)
    finally:
        conn.close()
    # If a pull transaction is unfinished (pre-pull in flight, receipt timed
    # out, resumed after restart), continue THAT one instead of opening a
    # new request.
    with PULL_LOCK:
        data, error = _pull_locked(
            continue_request_id=pending["request_id"] if pending else None
        )
    if error:
        return json_error(f"center unreachable: {error}", 503)
    return redirect(url_for("dashboard")) if not request.is_json else json_ok(data)


# --------------------------------------------------------------------------
# Tail return at shift handover
# --------------------------------------------------------------------------
@app.post("/return-tail")
def return_tail():
    """Stop issuing the active tail locally, then ask the center to recycle it."""
    conn = connect(DB_PATH)
    try:
        seg = _current_segment(conn)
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
        payload = json.dumps(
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
        body = json.loads(row["payload"])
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
        # Back online. Grants that arrived late (while offline) take effect
        # only now; an unfinished pull is resumed with its original request;
        # pending returns are replayed; issued numbers are pushed up.
        conn = connect(DB_PATH)
        conn.execute("UPDATE segments SET status='active' WHERE status='held'")
        pending_pull = _pending_pull(conn)
        pending_returns = conn.execute(
            "SELECT request_id, grant_id FROM pending_calls WHERE kind='return'"
        ).fetchall()
        conn.close()
        if pending_pull is not None:
            with PULL_LOCK:
                _pull_locked(continue_request_id=pending_pull["request_id"])
        for row in pending_returns:
            _attempt_return(row["request_id"], row["grant_id"])
        sync_issued_numbers()
    return redirect(url_for("dashboard"))


@app.get("/api/overview")
def api_overview():
    conn = connect(DB_PATH)
    try:
        segments = [dict(r) for r in conn.execute(
            "SELECT * FROM segments ORDER BY rowid").fetchall()]
        issued = [dict(r) for r in conn.execute(
            "SELECT * FROM serial_issues ORDER BY serial_no").fetchall()]
        pending = [dict(r) for r in conn.execute(
            "SELECT * FROM pending_calls ORDER BY created_at").fetchall()]
        offline = is_offline(conn)
        stock = _stock(conn, "active")
        held_stock = _stock(conn, "held")
    finally:
        conn.close()
    return json_ok({
        "station_id": STATION_ID,
        "offline": offline,
        "local_stock": stock,
        "held_stock": held_stock,
        "segments": segments,
        "issued": issued,
        "pending_calls": pending,
    })


@app.get("/")
def dashboard():
    conn = connect(DB_PATH)
    try:
        segments = conn.execute(
            "SELECT * FROM segments ORDER BY rowid"
        ).fetchall()
        issued = conn.execute(
            "SELECT * FROM serial_issues ORDER BY serial_no DESC LIMIT 100"
        ).fetchall()
        pending = conn.execute(
            "SELECT * FROM pending_calls ORDER BY created_at"
        ).fetchall()
        offline = is_offline(conn)
        stock = _stock(conn, "active")
        held_stock = _stock(conn, "held")
        pending_pull = _pending_pull(conn)
    finally:
        conn.close()
    return render_template(
        "station.html",
        station_id=STATION_ID,
        segments=segments,
        issued=issued,
        pending=pending,
        pending_pull=pending_pull,
        offline=offline,
        stock=stock,
        held_stock=held_stock,
    )


@app.get("/healthz")
def healthz():
    return json_ok({"service": "station", "station_id": STATION_ID})


init_db()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            threaded=True)
