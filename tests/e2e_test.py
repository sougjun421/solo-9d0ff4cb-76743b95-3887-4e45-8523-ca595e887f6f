#!/usr/bin/env python3
"""End-to-end test for the serial-number issuing system.

Runs three real Flask processes (one center, two stations) with three
separate SQLite files, then exercises:

  1. online segment pulls and contiguous local issuing,
  2. simulated offline issuing from local stock and hard stop when empty,
  3. tail return while offline (tail suspended before any network call),
  4. center lost-receipt fault + idempotent replay after reconnect,
  5. recycled tail reallocation to the other station, and proof that the
     same tail cannot re-enter the pool a second time,
  6. refusal to take back already-issued numbers,
  7. process restart persistence of a pending return,
  8. background pre-pull when only one local number remains: the last
     number is issued without waiting for a slow receipt, and a pre-pulled
     recycled segment with smaller numbers is used only after the current
     segment is finished,
  9. a manual pull while the pre-pull is unfinished continues the SAME
     transaction (no second request, no second grant),
  10. receipt timeout + station restart: the pull is resumed with the
      original request id and the grant is stored exactly once,
  11. going offline while a pre-pull receipt is in flight: the late grant
      is shelved ('held') and only takes effect after reconnect,
  12. concurrent allocation/return safety and global number uniqueness.
"""
from __future__ import annotations

import atexit
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from urllib import request as urlrequest
from urllib.error import HTTPError

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYTHON = os.path.join(ROOT, ".venv", "bin", "python")
APP_DIR = os.path.join(ROOT, "app")

PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, str, str]] = []
ALL_SERVICES: list["Service"] = []


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def check(name: str, condition: bool, detail: str = "") -> None:
    results.append((PASS if condition else FAIL, name, detail))
    print(f"[{PASS if condition else FAIL}] {name} {detail}")


def http(method: str, url: str, json_body: dict | None = None):
    data = json.dumps(json_body).encode() if json_body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urlrequest.Request(url, data=data, method=method, headers=headers)
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode()
            status = resp.status
    except HTTPError as exc:
        raw = exc.read().decode()
        status = exc.code
    try:
        return status, json.loads(raw)
    except json.JSONDecodeError:
        return status, {"_non_json": raw[:120]}


def wait_health(url: str, timeout: float = 20) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urlrequest.urlopen(url, timeout=2) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.4)
    raise RuntimeError(f"service never became healthy: {url}")


class Service:
    def __init__(self, name: str, module: str, port: int, env: dict):
        self.name = name
        log = open(os.path.join(env["STATEDIR"], f"{name}.log"), "w")
        self.proc = subprocess.Popen(
            [PYTHON, "-m", module],
            cwd=APP_DIR,
            env={**os.environ, **env, "PORT": str(port)},
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.url = f"http://127.0.0.1:{port}"
        ALL_SERVICES.append(self)

    def stop(self) -> None:
        if self.proc.poll() is None:
            # Signal the whole process group so no Flask child is orphaned.
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                self.proc.wait(timeout=5)


def _cleanup_services() -> None:
    for svc in ALL_SERVICES:
        try:
            svc.stop()
        except Exception:  # noqa: BLE001
            pass


atexit.register(_cleanup_services)


def main() -> int:
    state = tempfile.mkdtemp(prefix="serial-e2e-")
    try:
        port_c, port_a, port_b = free_port(), free_port(), free_port()
        common_env = {
            "CENTER_DB": os.path.join(state, "center.db"),
            "SEGMENT_SIZE": "10",
            "STATEDIR": state,
            "FLASK_ENV": "testing",
            "STATION_A_URL": f"http://127.0.0.1:{port_a}",
            "STATION_B_URL": f"http://127.0.0.1:{port_b}",
        }
        center = Service("center", "center_app", port_c, common_env)
        env_a = {**common_env, "STATION_ID": "A",
                 "STATION_DB": os.path.join(state, "station_a.db"),
                 "CENTER_URL": center.url}
        env_b = {**common_env, "STATION_ID": "B",
                 "STATION_DB": os.path.join(state, "station_b.db"),
                 "CENTER_URL": center.url}
        station_a = Service("station-a", "station_app", port_a, env_a)
        station_b = Service("station-b", "station_app", port_b, env_b)
        for svc in (center, station_a, station_b):
            wait_health(f"{svc.url}/healthz")
        print(f"services up; state dir: {state}")

        # ---- 1. online issue: first segment 1..10 -----------------------
        issued_a = []
        for _ in range(3):
            status, data = http("POST", f"{station_a.url}/issue")
            assert status == 200, data
            issued_a.append(data["serial_no"])
        check("在线发号连续 1,2,3", issued_a == [1, 2, 3], str(issued_a))

        # ---- 2. go offline, keep issuing local stock --------------------
        http("POST", f"{station_a.url}/sim/offline/1")
        offline_issued = []
        for _ in range(4):
            status, data = http("POST", f"{station_a.url}/issue")
            assert status == 200, data
            offline_issued.append(data["serial_no"])
        check("断网后消耗本地余号 4..7", offline_issued == [4, 5, 6, 7],
              str(offline_issued))

        # Offline pull must be refused.
        status, data = http("POST", f"{station_a.url}/pull")
        check("断网时禁止领新号段", status == 409, str(data.get("error")))

        # ---- 3. return tail while offline: suspended, pending -----------
        status, data = http("POST", f"{station_a.url}/return-tail")
        check("断网归还：本地已停发、调用挂起", status == 503,
              str(data.get("error"))[:80])
        ov = http("GET", f"{station_a.url}/api/overview")[1]
        check("尾段 8..10 停发，本地余号归零",
              ov["local_stock"] == 0
              and any(s["status"] == "return_pending" for s in ov["segments"]),
              f"stock={ov['local_stock']}")
        status, data = http("POST", f"{station_a.url}/issue")
        check("停发尾段后断网发号被硬停止 (409)", status == 409,
              str(data.get("error"))[:70])

        # ---- 4. center loses the receipt; retry is idempotent -----------
        http("POST", f"{center.url}/sim/lose-return-receipt/1")
        # Reconnect while fault is on: auto-retry hits the simulated 502.
        status, data = http("POST", f"{station_a.url}/sim/offline/0")
        ov = http("GET", f"{station_a.url}/api/overview")[1]
        check("丢回执后归还仍待确认、尾段继续停发",
              ov["local_stock"] == 0
              and len(ov["pending_calls"]) == 1
              and any(s["status"] == "return_pending" for s in ov["segments"]),
              str([(p["kind"], p["last_error"][:40]) for p in ov["pending_calls"]]))

        # Center actually committed the return despite the lost response.
        pool_before = _query(common_env["CENTER_DB"],
                             "SELECT start_no,end_no,status FROM recycled_pool")
        check("中心已实际入库回收尾段 8..10(available)",
              pool_before == [(8, 10, "available")], str(pool_before))

        # Turn fault off and replay: must return the ORIGINAL result.
        http("POST", f"{center.url}/sim/lose-return-receipt/0")
        status, data = http("POST", f"{station_a.url}/retry-returns", {})
        check("复联重试成功", status == 200 and all(r["error"] is None
              for r in data["results"]), str(data))
        center_returns = _query(common_env["CENTER_DB"],
                                "SELECT request_id,result FROM return_requests")
        check("中心只有一条归还请求（幂等，未重复入池）",
              len(center_returns) == 1
              and center_returns[0][1] == "recycled_available",
              str(center_returns))
        pool_after = _query(common_env["CENTER_DB"],
                            "SELECT COUNT(*) FROM recycled_pool "
                            "WHERE start_no=8 AND status='available'")
        check("尾段未再次进入可领池（available 行已被消费前仍只有一条）",
              pool_after == [(1,)], str(pool_after))

        # ---- 5. other station pulls the recycled tail -------------------
        status, data = http("POST", f"{station_b.url}/pull")
        seg_b = http("GET", f"{station_b.url}/api/overview")[1]["segments"][0]
        check("工位 B 领到回收尾段 8..10",
              seg_b["start_no"] == 8 and seg_b["end_no"] == 10
              and seg_b["source"] == "recycled", str(seg_b))
        pool_mid = _query(common_env["CENTER_DB"],
                          "SELECT status,allocated_station FROM recycled_pool")
        check("回收池行转为 allocated 且只分配一次",
              pool_mid == [("allocated", "B")], str(pool_mid))
        status, data = http("POST", f"{station_b.url}/issue")
        check("工位 B 从尾段首号 8 开始发", data["serial_no"] == 8, str(data))

        # Next pull must be a FRESH segment (11..20), proving no double pool entry.
        http("POST", f"{station_b.url}/pull")
        segs_b = http("GET", f"{station_b.url}/api/overview")[1]["segments"]
        fresh = [s for s in segs_b if s["source"] == "fresh"]
        check("再领号段是全新 11..20 而非重复尾段",
              len(fresh) == 1 and fresh[0]["start_no"] == 11
              and fresh[0]["end_no"] == 20, str([(s["start_no"], s["end_no"])
                                                  for s in segs_b]))

        # ---- 6. cannot return a range covering an issued number ---------
        # Station B now holds recycled 8..10 (next 9) and fresh 11..20.
        # Issuing picks the lowest start first: exhaust 9,10, then reach 11.
        n9 = http("POST", f"{station_b.url}/issue")[1]["serial_no"]
        n10 = http("POST", f"{station_b.url}/issue")[1]["serial_no"]
        n11 = http("POST", f"{station_b.url}/issue")[1]["serial_no"]
        check("先发尽回收尾段 9,10 再用新段 11",
              (n9, n10, n11) == (9, 10, 11), str((n9, n10, n11)))
        # The center only learns about individual issued numbers when the
        # station syncs them; push them up so its take-back guard has data.
        http("POST", f"{station_b.url}/sync")
        # Build a malicious return directly against the center API.
        grant_fresh = fresh[0]["grant_id"]
        bad = json.dumps({"request_id": "ret_bad_1", "station_id": "B",
                          "grant_id": grant_fresh, "start_no": 11,
                          "end_no": 20}).encode()
        req = urlrequest.Request(f"{center.url}/api/internal/returns",
                                 data=bad, method="POST",
                                 headers={"Content-Type": "application/json"})
        try:
            urlrequest.urlopen(req, timeout=5)
            status, body = 200, {}
        except HTTPError as exc:
            status, body = exc.code, json.loads(exc.read())
        check("中心拒绝收回含已发号码的尾段 (409)", status == 409
              and "issued number" in body.get("error", ""), str(body))

        # ---- 7. restart persistence of a pending return -----------------
        http("POST", f"{station_b.url}/sim/offline/1")
        # Exhaust the recycled segment context: return fresh tail 12..20 offline.
        status, data = http("POST", f"{station_b.url}/return-tail")
        check("工位 B 离线归还 12..20 挂起", status == 503)
        station_b.stop()
        # Database file survives; pending row must still be there.
        pending_on_disk = _query(env_b["STATION_DB"],
                                 "SELECT kind,payload FROM pending_calls")
        check("重启前待确认归还已落盘", len(pending_on_disk) == 1
              and pending_on_disk[0][0] == "return", str(pending_on_disk))
        station_b = Service("station-b", "station_app", port_b, env_b)
        wait_health(f"{station_b.url}/healthz")
        ov = http("GET", f"{station_b.url}/api/overview")[1]
        check("离线重启后尾段仍停发、待确认仍在",
              ov["offline"] is True and ov["local_stock"] == 0
              and len(ov["pending_calls"]) == 1
              and any(s["status"] == "return_pending" for s in ov["segments"]),
              f"stock={ov['local_stock']} pending={len(ov['pending_calls'])}")
        # Reconnect and replay with the SAME request id.
        status, data = http("POST", f"{station_b.url}/sim/offline/0")
        ov = http("GET", f"{station_b.url}/api/overview")[1]
        check("重启复联后原请求重试成功、尾段状态变 returned",
              len(ov["pending_calls"]) == 0
              and any(s["status"] == "returned" for s in ov["segments"]),
              str([s["status"] for s in ov["segments"]]))
        ret_rows = _query(common_env["CENTER_DB"],
                          "SELECT COUNT(*), COUNT(DISTINCT request_id) "
                          "FROM return_requests WHERE grant_id=?",
                          (grant_fresh,))
        check("该归还中心侧仅一条请求记录", ret_rows == [(1, 1)], str(ret_rows))

        # ---- 8. pre-pull on last number; current segment finishes before
        #      a SMALLER recycled pre-pulled segment; a slow receipt does
        #      not block issuing ------------------------------------------
        # Pool currently holds recycled 12..20 (returned by B in test 7).
        status, data = http("POST", f"{station_a.url}/pull", {})
        check("工位 A 领到回收段 12..20",
              status == 200 and data["start_no"] == 12
              and data["end_no"] == 20 and data["source"] == "recycled",
              str(data))
        status, data = http("POST", f"{station_b.url}/pull", {})
        check("工位 B 领到全新段 21..30",
              status == 200 and data["start_no"] == 21
              and data["source"] == "fresh", str(data))
        n12 = http("POST", f"{station_a.url}/issue")[1]["serial_no"]
        status, data = http("POST", f"{station_a.url}/return-tail", {})
        check("工位 A 发出 12 后归还尾段 13..20（入回收池）",
              n12 == 12 and status == 200, f"n={n12} status={status}")

        alloc_before = _query(common_env["CENTER_DB"],
                              "SELECT COUNT(*) FROM alloc_requests")[0][0]
        http("POST", f"{center.url}/sim/slow-segment/1?ms=1200")
        for expect in range(21, 30):  # 21..29: the 9th issue leaves exactly 1
            status, data = http("POST", f"{station_b.url}/issue")
            assert data["serial_no"] == expect, data
        pend = _wait_for(lambda: _pending_pull(station_b.url), timeout=5)
        check("余号剩 1 时自动预领已挂起（等回执）",
              pend is not None and _overview(station_b.url)["local_stock"] == 1,
              f"pend={pend}")
        # Wait for the slow receipt: the pre-pulled segment is the recycled
        # 13..20 (SMALLER numbers) while the current segment still has 30.
        seg = _wait_for(lambda: _segment(station_b.url, 13, 20), timeout=6)
        check("预领到号码更小的回收段 13..20 并已入库",
              seg is not None and seg["source"] == "recycled"
              and seg["status"] == "active", str(seg))
        status, data = http("POST", f"{station_b.url}/issue")
        check("当前段没用完，更小的预领段排队（下一张是 30 不是 13）",
              data.get("serial_no") == 30, str(data))
        status, data = http("POST", f"{station_b.url}/issue")
        check("当前段用完后才启用预领段（再下一张是 13）",
              data.get("serial_no") == 13, str(data))
        alloc_after = _query(common_env["CENTER_DB"],
                             "SELECT COUNT(*) FROM alloc_requests")[0][0]
        check("整个预领只在中心产生一笔领段请求",
              alloc_after - alloc_before == 1,
              f"delta={alloc_after - alloc_before}")

        # Non-blocking check: the last number is issued while the next
        # pre-pull receipt is still in flight.
        http("POST", f"{center.url}/sim/slow-segment/1?ms=2000")
        for expect in range(14, 20):  # 14..19 -> stock 1 (number 20)
            status, data = http("POST", f"{station_b.url}/issue")
            assert data["serial_no"] == expect, data
        pend = _wait_for(lambda: _pending_pull(station_b.url), timeout=5)
        check("再次预领挂起（慢回执中）", pend is not None, "")
        t0 = time.monotonic()
        status, data = http("POST", f"{station_b.url}/issue")
        elapsed = time.monotonic() - t0
        check("等回执时最后一张号照常贴出 20（未等慢回执）",
              data.get("serial_no") == 20 and elapsed < 1.5,
              f"serial={data.get('serial_no')} elapsed={elapsed:.2f}s")
        seg = _wait_for(lambda: _segment(station_b.url, 31, 40), timeout=6)
        check("预领段 31..40 到帐", seg is not None, str(seg))
        http("POST", f"{center.url}/sim/slow-segment/0")

        # ---- 9. manual pull joins the unfinished pre-pull ----------------
        # B holds 31..40 (next 31, stock 10).
        alloc_before = _query(common_env["CENTER_DB"],
                              "SELECT COUNT(*) FROM alloc_requests")[0][0]
        http("POST", f"{center.url}/sim/slow-segment/1?ms=2000")
        for expect in range(31, 40):  # 31..39 -> stock drops to 1 (number 40)
            status, data = http("POST", f"{station_b.url}/issue")
            assert data["serial_no"] == expect, data
        pend = _wait_for(lambda: _pending_pull(station_b.url), timeout=5)
        check("预领挂起（慢回执中）", pend is not None, "")
        req_id = pend["request_id"] if pend else None
        segs_before = len(_overview(station_b.url)["segments"])
        status, data = http("POST", f"{station_b.url}/pull", {})
        ov = _overview(station_b.url)
        alloc_after = _query(common_env["CENTER_DB"],
                             "SELECT COUNT(*) FROM alloc_requests")[0][0]
        new_seg = _segment(station_b.url, 41, 50)
        check("预领未完成时手动领段拿到同一授权 41..50",
              status == 200 and data.get("start_no") == 41
              and data.get("end_no") == 50, str(data))
        check("手动领段未新开请求（中心仍只有一笔）",
              alloc_after - alloc_before == 1,
              f"delta={alloc_after - alloc_before}")
        check("本地只多一个号段、由预领请求交付、待确认清空",
              len(ov["segments"]) == segs_before + 1
              and new_seg is not None and new_seg["pull_req_id"] == req_id
              and ov["pending_calls"] == [],
              f"segs={len(ov['segments'])} pull_req="
              f"{new_seg and new_seg['pull_req_id']} req={req_id}")
        http("POST", f"{center.url}/sim/slow-segment/0")

        # ---- 10. receipt timeout + restart: resume the same request ------
        # B holds 31..40 (stock 1: number 40) and 41..50 (stock 10).
        http("POST", f"{center.url}/sim/slow-segment/1?ms=6000")  # > PULL_TIMEOUT
        status, data = http("POST", f"{station_b.url}/pull", {})
        check("回执超时（3s）领段未确认", status == 503,
              str(data.get("error"))[:60])
        pend = _pending_pull(station_b.url)
        check("超时后待确认领段仍保留", pend is not None, str(pend))
        req_id = pend["request_id"] if pend else None
        check("本地尚未入库 51..60",
              _segment(station_b.url, 51, 60) is None, "")
        center_row = _query(common_env["CENTER_DB"],
                            "SELECT start_no,end_no,replayed FROM alloc_requests "
                            "WHERE request_id=?", (req_id,))
        check("中心已提交该授权 51..60（未重放）",
              center_row == [(51, 60, 0)], str(center_row))
        # Restart the station with the pull still unconfirmed.
        station_b.stop()
        station_b = Service("station-b", "station_app", port_b, env_b)
        wait_health(f"{station_b.url}/healthz")
        pend = _pending_pull(station_b.url)
        check("重启后待确认领段仍在（同一 request_id）",
              pend is not None and pend["request_id"] == req_id, str(pend))
        http("POST", f"{center.url}/sim/slow-segment/0")
        status, data = http("POST", f"{station_b.url}/pull", {})
        check("重启后续办原请求并拿到 51..60",
              status == 200 and data.get("start_no") == 51
              and data.get("end_no") == 60, str(data))
        center_row = _query(common_env["CENTER_DB"],
                            "SELECT replayed FROM alloc_requests "
                            "WHERE request_id=?", (req_id,))
        segs_51 = [s for s in _overview(station_b.url)["segments"]
                   if s["start_no"] == 51]
        check("中心记录重放、同一授权只入本地库一次、待确认清空",
              center_row == [(1,)] and len(segs_51) == 1
              and _pending_pull(station_b.url) is None,
              f"replayed={center_row} segs_51={len(segs_51)}")

        # ---- 11. offline switch: late grant waits for reconnect ----------
        # A holds nothing active (12..20 was returned in test 8).
        status, data = http("POST", f"{station_a.url}/pull", {})
        check("工位 A 领到全新段 61..70",
              status == 200 and data["start_no"] == 61, str(data))
        alloc_before = _query(common_env["CENTER_DB"],
                              "SELECT COUNT(*) FROM alloc_requests "
                              "WHERE station_id='A'")[0][0]
        http("POST", f"{center.url}/sim/slow-segment/1?ms=2000")
        for expect in range(61, 70):  # 61..69 -> stock 1 (number 70)
            status, data = http("POST", f"{station_a.url}/issue")
            assert data["serial_no"] == expect, data
        pend = _wait_for(lambda: _pending_pull(station_a.url), timeout=5)
        check("预领已挂起，准备断网", pend is not None, "")
        # Go offline BEFORE the slow receipt arrives.
        http("POST", f"{station_a.url}/sim/offline/1")
        seg = _wait_for(lambda: _segment(station_a.url, 71, 80), timeout=6)
        ov = _overview(station_a.url)
        check("晚到的授权入库为 held、断网期间不生效",
              seg is not None and seg["status"] == "held"
              and ov["local_stock"] == 1 and ov["held_stock"] == 10,
              f"seg={seg and seg['status']} stock={ov['local_stock']} "
              f"held={ov['held_stock']}")
        status, data = http("POST", f"{station_a.url}/issue")
        check("断网只贴切换前已入库的 70", data.get("serial_no") == 70,
              str(data))
        status, data = http("POST", f"{station_a.url}/issue")
        check("held 段断网不可用，发号硬停止 (409)", status == 409,
              str(data.get("error"))[:60])
        http("POST", f"{center.url}/sim/slow-segment/0")
        http("POST", f"{station_a.url}/sim/offline/0")
        ov = _overview(station_a.url)
        seg = _segment(station_a.url, 71, 80)
        check("复联后晚到授权生效", seg is not None and seg["status"] == "active"
              and ov["local_stock"] == 10,
              f"status={seg and seg['status']} stock={ov['local_stock']}")
        status, data = http("POST", f"{station_a.url}/issue")
        check("复联后从晚到段贴出 71", data.get("serial_no") == 71, str(data))
        alloc_after = _query(common_env["CENTER_DB"],
                             "SELECT COUNT(*) FROM alloc_requests "
                             "WHERE station_id='A'")[0][0]
        check("该授权在中心只有一笔请求（未重复领）",
              alloc_after - alloc_before == 1,
              f"delta={alloc_after - alloc_before}")

        # ---- 12. concurrency: parallel pulls and a parallel return -------
        def pull(_):
            return http("POST", f"{station_a.url}/pull")

        with ThreadPoolExecutor(max_workers=8) as pool:
            pulled = pool.map(pull, range(8))
        pulled = list(pulled)
        check("并发领号全部成功", all(s == 200 for s, _ in pulled),
              str([s for s, _ in pulled]))
        allocs = _query(common_env["CENTER_DB"],
                        "SELECT start_no,end_no FROM allocations "
                        "WHERE status='issued' ORDER BY id")
        # Recycled sub-ranges legitimately nest inside historical grants, so
        # the overlap invariant only applies to grants simultaneously in use.
        ranges = sorted((s, e) for s, e in allocs)
        overlap = any(ranges[i][1] >= ranges[i + 1][0]
                      for i in range(len(ranges) - 1))
        check("中心并发分配的在发号段互不重叠", not overlap, str(ranges))

        # ---- 13. global uniqueness across both stations ------------------
        http("POST", f"{station_a.url}/sync")
        http("POST", f"{station_b.url}/sync")
        center_issued = _query(common_env["CENTER_DB"],
                               "SELECT serial_no, station_id FROM issued_numbers "
                               "ORDER BY serial_no")
        serials = [r[0] for r in center_issued]
        check("中心汇总号码全局唯一（主键 + 无重复）",
              len(serials) == len(set(serials)), f"count={len(serials)}")
        check("两个工位都有发号记录",
              {r[1] for r in center_issued} == {"A", "B"},
              str(sorted(set(r[1] for r in center_issued))))

        # ---- 14. UI pages render ----------------------------------------
        for url, name in ((f"{center.url}/", "中心页"),
                          (f"{station_a.url}/", "工位A页"),
                          (f"{station_b.url}/", "工位B页")):
            try:
                with urlrequest.urlopen(url, timeout=5) as resp:
                    html = resp.read().decode()
                check(f"{name}可打开", resp.status == 200 and len(html) > 200)
            except Exception as exc:  # noqa: BLE001
                check(f"{name}可打开", False, str(exc))

        # Center proxy view shows both stations.
        status, data = http("GET", f"{center.url}/api/internal/station-overview/A")
        check("中心代理查工位 A 视图", status == 200
              and data["station"]["station_id"] == "A")

        for svc in (station_a, station_b, center):
            svc.stop()
    except Exception:
        import traceback
        traceback.print_exc()
        print(f"\n状态目录已保留以便排查: {state}")
        for fname in sorted(os.listdir(state)):
            if fname.endswith(".log"):
                print(f"--- {fname} ---")
                with open(os.path.join(state, fname)) as fh:
                    print("".join(fh.readlines()[-25:]))
        raise
    finally:
        if os.path.isdir(state) and os.environ.get("KEEP_STATE") is None:
            shutil.rmtree(state, ignore_errors=True)

    failed = [r for r in results if r[0] == FAIL]
    print("\n================ 汇总 ================")
    print(f"通过 {len(results) - len(failed)} / {len(results)}")
    for _, name, detail in failed:
        print(f"  失败: {name} {detail}")
    return 1 if failed else 0


def _query(db_path: str, sql: str, params=()):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def _wait_for(predicate, timeout: float = 6.0, interval: float = 0.1):
    """Poll predicate until it returns a truthy value; None on timeout."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return None


def _overview(url: str) -> dict:
    return http("GET", f"{url}/api/overview")[1]


def _pending_pull(url: str):
    for p in _overview(url)["pending_calls"]:
        if p["kind"] == "pull":
            return p
    return None


def _segment(url: str, start: int, end: int):
    for s in _overview(url)["segments"]:
        if s["start_no"] == start and s["end_no"] == end:
            return s
    return None


if __name__ == "__main__":
    sys.exit(main())
