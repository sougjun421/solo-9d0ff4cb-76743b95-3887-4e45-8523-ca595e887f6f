"""Issuing center service.

The center owns the global serial sequence. It hands out *segments*
(contiguous number ranges) to work stations and receives returned tail
segments. It never issues individual serial numbers itself.

Database: a single SQLite file private to this process.
"""
from __future__ import annotations

import os
import sqlite3
import time

from flask import Flask, redirect, render_template, request, url_for

from common import connect, env, json_error, json_ok, new_id, utcnow

SEGMENT_SIZE = int(os.environ.get("SEGMENT_SIZE", "10"))
DB_PATH = env("CENTER_DB", "/data/center.db")
SLOW_SEGMENT_DEFAULT_MS = int(os.environ.get("SLOW_SEGMENT_MS", "2000"))

app = Flask(__name__)


# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
def init_db() -> None:
    conn = connect(DB_PATH)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            -- Idempotency ledger for segment-grant requests.
            CREATE TABLE IF NOT EXISTS alloc_requests (
                request_id TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                source     TEXT NOT NULL CHECK (source IN ('fresh','recycled')),
                replayed   INTEGER NOT NULL DEFAULT 0
            );

            -- Every segment ever handed to a station.
            CREATE TABLE IF NOT EXISTS allocations (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                grant_id   TEXT NOT NULL UNIQUE,
                station_id TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                source     TEXT NOT NULL CHECK (source IN ('fresh','recycled')),
                status     TEXT NOT NULL
                           CHECK (status IN ('issued','returned','reallocated')),
                issued_at  TEXT NOT NULL,
                returned_at TEXT
            );

            -- Returned tail segments. Only rows in status 'available' may be
            -- handed out again, and at most once. A second return moves the
            -- segment to 'quarantined', so it can never re-enter the pool.
            CREATE TABLE IF NOT EXISTS recycled_pool (
                id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                grant_id           TEXT NOT NULL,
                origin_station_id  TEXT NOT NULL,
                start_no           INTEGER NOT NULL,
                end_no             INTEGER NOT NULL,
                status             TEXT NOT NULL
                                   CHECK (status IN ('available','allocated','quarantined')),
                returned_at        TEXT NOT NULL,
                allocated_at       TEXT,
                allocated_station  TEXT
            );

            -- Idempotency ledger for return requests (receipts may be lost).
            CREATE TABLE IF NOT EXISTS return_requests (
                request_id TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                result     TEXT NOT NULL
            );

            -- Serial numbers that stations report as actually issued.
            CREATE TABLE IF NOT EXISTS issued_numbers (
                serial_no  INTEGER PRIMARY KEY,
                station_id TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                issued_at  TEXT NOT NULL
            );

            -- Simulation switches persisted across restarts.
            CREATE TABLE IF NOT EXISTS sim_flags (
                key   TEXT PRIMARY KEY,
                value INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('next_fresh_start', '1')"
        )
        conn.execute(
            "INSERT OR IGNORE INTO sim_flags(key, value) VALUES ('lose_return_receipt', 0)"
        )
        conn.execute(
            "INSERT OR IGNORE INTO sim_flags(key, value) "
            "VALUES ('slow_segment_receipt', 0)"
        )
        conn.execute(
            "INSERT OR IGNORE INTO sim_flags(key, value) VALUES ('slow_segment_ms', ?)",
            (str(SLOW_SEGMENT_DEFAULT_MS),),
        )
    finally:
        conn.close()


def get_flag(conn: sqlite3.Connection, key: str) -> bool:
    row = conn.execute("SELECT value FROM sim_flags WHERE key=?", (key,)).fetchone()
    return bool(row and row["value"])


def _maybe_slow_receipt(conn: sqlite3.Connection) -> None:
    """Fault injection: the allocation is already committed; only the
    receipt back to the station is delayed (simulates a congested network).
    A station-side timeout then looks like a lost receipt while the grant
    itself is durable and will be replayed."""
    if get_flag(conn, "slow_segment_receipt"):
        row = conn.execute(
            "SELECT value FROM sim_flags WHERE key='slow_segment_ms'"
        ).fetchone()
        time.sleep(int(row["value"]) / 1000.0)


# --------------------------------------------------------------------------
# Internal API used by work stations
# --------------------------------------------------------------------------
@app.post("/api/internal/segments")
def allocate_segment():
    payload = request.get_json(silent=True) or {}
    request_id = payload.get("request_id")
    station_id = payload.get("station_id")
    if not request_id or not station_id:
        return json_error("request_id and station_id are required")

    conn = connect(DB_PATH)
    try:
        # Idempotent replay: a retried pull gets the *same* grant back.
        replay = conn.execute(
            "SELECT * FROM alloc_requests WHERE request_id=?", (request_id,)
        ).fetchone()
        if replay:
            conn.execute(
                "UPDATE alloc_requests SET replayed=1 WHERE request_id=?",
                (request_id,),
            )
            _maybe_slow_receipt(conn)
            return json_ok(
                {
                    "grant_id": replay["grant_id"],
                    "start_no": replay["start_no"],
                    "end_no": replay["end_no"],
                    "replayed": True,
                }
            )

        conn.execute("BEGIN IMMEDIATE")
        grant_id = new_id("grant")
        now = utcnow()
        source = "fresh"

        # Prefer an available recycled tail, strictly oldest first. A recycled
        # range gets a brand-new grant id for its new owner; the pool row keeps
        # the lineage of the original grant.
        recycled = conn.execute(
            "SELECT * FROM recycled_pool WHERE status='available' "
            "ORDER BY id LIMIT 1"
        ).fetchone()
        if recycled:
            start_no, end_no = recycled["start_no"], recycled["end_no"]
            source = "recycled"
            conn.execute(
                "UPDATE recycled_pool SET status='allocated', allocated_at=?, "
                "allocated_station=? WHERE id=? AND status='available'",
                (now, station_id, recycled["id"]),
            )
        else:
            row = conn.execute(
                "SELECT value FROM meta WHERE key='next_fresh_start'"
            ).fetchone()
            start_no = int(row["value"])
            end_no = start_no + SEGMENT_SIZE - 1
            conn.execute(
                "UPDATE meta SET value=? WHERE key='next_fresh_start'",
                (str(end_no + 1),),
            )

        conn.execute(
            "INSERT INTO alloc_requests(request_id, station_id, created_at, "
            "grant_id, start_no, end_no, source) VALUES (?,?,?,?,?,?,?)",
            (request_id, station_id, now, grant_id, start_no, end_no, source),
        )
        conn.execute(
            "INSERT INTO allocations(grant_id, station_id, start_no, end_no, "
            "source, status, issued_at) VALUES (?,?,?,?,?,'issued',?)",
            (grant_id, station_id, start_no, end_no, source, now),
        )
        conn.commit()
        _maybe_slow_receipt(conn)
        return json_ok(
            {
                "grant_id": grant_id,
                "start_no": start_no,
                "end_no": end_no,
                "source": source,
                "replayed": False,
            }
        )
    except Exception as exc:  # pragma: no cover - defensive rollback
        conn.rollback()
        return json_error(f"allocation failed: {exc}", 500)
    finally:
        conn.close()


@app.post("/api/internal/returns")
def return_segment():
    payload = request.get_json(silent=True) or {}
    request_id = payload.get("request_id")
    station_id = payload.get("station_id")
    grant_id = payload.get("grant_id")
    start_no = payload.get("start_no")
    end_no = payload.get("end_no")
    if not all([request_id, station_id, grant_id, isinstance(start_no, int),
                isinstance(end_no, int)]):
        return json_error("request_id, station_id, grant_id, start_no, end_no required")

    conn = connect(DB_PATH)
    try:
        # Idempotent replay: the retried return receives the original result.
        prior = conn.execute(
            "SELECT result FROM return_requests WHERE request_id=?", (request_id,)
        ).fetchone()
        if prior:
            result = dict(
                ok=True,
                replayed=True,
                grant_id=grant_id,
                start_no=start_no,
                end_no=end_no,
                disposition=prior["result"],
            )
            return _maybe_lose_receipt(conn, result)

        allocation = conn.execute(
            "SELECT * FROM allocations WHERE grant_id=? AND station_id=?",
            (grant_id, station_id),
        ).fetchone()
        if allocation is None:
            return json_error("grant not found for this station", 404)
        if allocation["status"] != "issued":
            # Already returned once. The tail must not enter the pool again.
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO return_requests(request_id, station_id, grant_id, "
                "start_no, end_no, created_at, result) VALUES (?,?,?,?,?,?,?)",
                (request_id, station_id, grant_id, start_no, end_no,
                 utcnow(), "rejected_double_return"),
            )
            conn.execute(
                "UPDATE recycled_pool SET status='quarantined' "
                "WHERE grant_id=? AND status='allocated'",
                (grant_id,),
            )
            conn.commit()
            return _maybe_lose_receipt(
                conn,
                dict(ok=True, replayed=False, grant_id=grant_id,
                     start_no=start_no, end_no=end_no,
                     disposition="rejected_double_return"),
            )

        # The returned tail is the unused suffix of the station's grant.
        if not (allocation["start_no"] <= start_no <= end_no
                <= allocation["end_no"]):
            return json_error("returned tail is not a suffix of the grant")

        # Guard: numbers already issued can never be taken back.
        used = conn.execute(
            "SELECT COUNT(*) AS c FROM issued_numbers "
            "WHERE station_id=? AND serial_no BETWEEN ? AND ?",
            (station_id, start_no, end_no),
        ).fetchone()["c"]
        if used:
            return json_error(
                f"refused: {used} issued number(s) inside returned tail", 409
            )

        conn.execute("BEGIN IMMEDIATE")
        now = utcnow()
        conn.execute(
            "UPDATE allocations SET status='returned', returned_at=? WHERE grant_id=?",
            (now, grant_id),
        )
        conn.execute(
            "INSERT INTO recycled_pool(grant_id, origin_station_id, start_no, "
            "end_no, status, returned_at) VALUES (?,?,?,?,'available',?)",
            (grant_id, station_id, start_no, end_no, now),
        )
        conn.execute(
            "INSERT INTO return_requests(request_id, station_id, grant_id, "
            "start_no, end_no, created_at, result) VALUES (?,?,?,?,?,?,?)",
            (request_id, station_id, grant_id, start_no, end_no, now,
             "recycled_available"),
        )
        conn.commit()
        return _maybe_lose_receipt(
            conn,
            dict(ok=True, replayed=False, grant_id=grant_id, start_no=start_no,
                 end_no=end_no, disposition="recycled_available"),
        )
    except Exception as exc:  # pragma: no cover
        conn.rollback()
        return json_error(f"return failed: {exc}", 500)
    finally:
        conn.close()


def _maybe_lose_receipt(conn: sqlite3.Connection, result: dict):
    """Fault injection: pretend the response to the station was lost."""
    if get_flag(conn, "lose_return_receipt"):
        response = json_error("simulated lost receipt (center committed the return)",
                              502)
        return response
    return json_ok(result)


@app.post("/api/internal/issued")
def report_issued():
    payload = request.get_json(silent=True) or {}
    station_id = payload.get("station_id")
    numbers = payload.get("numbers") or []
    if not station_id or not isinstance(numbers, list):
        return json_error("station_id and numbers[] required")
    conn = connect(DB_PATH)
    try:
        conn.execute("BEGIN IMMEDIATE")
        accepted, duplicates = 0, 0
        for item in numbers:
            try:
                serial_no = int(item["serial_no"])
                grant_id = item["grant_id"]
                issued_at = item["issued_at"]
            except (KeyError, TypeError, ValueError):
                conn.rollback()
                return json_error("each number needs serial_no, grant_id, issued_at")
            try:
                conn.execute(
                    "INSERT INTO issued_numbers(serial_no, station_id, grant_id, "
                    "issued_at) VALUES (?,?,?,?)",
                    (serial_no, station_id, grant_id, issued_at),
                )
                accepted += 1
            except sqlite3.IntegrityError:
                # Same serial reported twice (or a real global collision): keep
                # the first owner and surface the conflict.
                duplicates += 1
        conn.commit()
        return json_ok({"accepted": accepted, "duplicates": duplicates})
    finally:
        conn.close()


@app.get("/api/internal/station-overview/<station_id>")
def station_overview(station_id: str):
    """Used by the center dashboard to proxy a station's local view."""
    import requests
    base = os.environ.get(f"STATION_{station_id.upper()}_URL")
    if not base:
        return json_error(f"no URL configured for station {station_id}", 502)
    try:
        resp = requests.get(f"{base}/api/overview", timeout=3)
    except requests.RequestException as exc:
        return json_error(f"station unreachable: {exc}", 503)
    if resp.status_code != 200:
        return json_error(f"station returned HTTP {resp.status_code}", 503)
    return json_ok({"station": resp.json()})


# --------------------------------------------------------------------------
# Dashboard UI
# --------------------------------------------------------------------------
@app.get("/")
def dashboard():
    conn = connect(DB_PATH)
    try:
        next_start = conn.execute(
            "SELECT value FROM meta WHERE key='next_fresh_start'"
        ).fetchone()["value"]
        allocations = conn.execute(
            "SELECT * FROM allocations ORDER BY id"
        ).fetchall()
        alloc_requests = conn.execute(
            "SELECT * FROM alloc_requests ORDER BY created_at DESC, rowid DESC "
            "LIMIT 30"
        ).fetchall()
        pool = conn.execute(
            "SELECT * FROM recycled_pool ORDER BY id"
        ).fetchall()
        returns = conn.execute(
            "SELECT * FROM return_requests ORDER BY created_at DESC, rowid DESC "
            "LIMIT 20"
        ).fetchall()
        issued = conn.execute(
            "SELECT * FROM issued_numbers ORDER BY serial_no"
        ).fetchall()
        lose_receipt = get_flag(conn, "lose_return_receipt")
        slow_receipt = get_flag(conn, "slow_segment_receipt")
        slow_ms = conn.execute(
            "SELECT value FROM sim_flags WHERE key='slow_segment_ms'"
        ).fetchone()["value"]
    finally:
        conn.close()

    # Proxy station views; offline stations simply show as unreachable.
    import requests
    station_views = {}
    for sid in ("A", "B"):
        base = os.environ.get(f"STATION_{sid}_URL")
        if not base:
            continue
        try:
            r = requests.get(f"{base}/api/overview", timeout=2)
            station_views[sid] = r.json() if r.status_code == 200 else None
        except requests.RequestException:
            station_views[sid] = None

    return render_template(
        "center.html",
        next_start=next_start,
        segment_size=SEGMENT_SIZE,
        allocations=allocations,
        alloc_requests=alloc_requests,
        pool=pool,
        returns=returns,
        issued=issued,
        lose_receipt=lose_receipt,
        slow_receipt=slow_receipt,
        slow_ms=slow_ms,
        station_views=station_views,
    )


@app.post("/sim/lose-return-receipt/<int:on>")
def sim_lose_receipt(on: int):
    conn = connect(DB_PATH)
    try:
        conn.execute(
            "UPDATE sim_flags SET value=? WHERE key='lose_return_receipt'",
            (1 if on else 0,),
        )
    finally:
        conn.close()
    return redirect(url_for("dashboard"))


@app.post("/sim/slow-segment/<int:on>")
def sim_slow_segment(on: int):
    """Toggle the slow-segment-receipt fault; optional ?ms= sets the delay."""
    ms = request.values.get("ms", type=int)
    conn = connect(DB_PATH)
    try:
        conn.execute(
            "UPDATE sim_flags SET value=? WHERE key='slow_segment_receipt'",
            (1 if on else 0,),
        )
        if ms is not None and ms >= 0:
            conn.execute(
                "UPDATE sim_flags SET value=? WHERE key='slow_segment_ms'", (ms,)
            )
    finally:
        conn.close()
    return redirect(url_for("dashboard"))


@app.get("/healthz")
def healthz():
    return json_ok({"service": "center"})


init_db()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            threaded=True)
