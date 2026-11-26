#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Stage 2 公开连通性冒烟脚本（smoke_stage2.py）。

仅检验 Stage 2 新增入口可访问性、OMNISYNC_ROLE=dev 防写护栏及 prod_forensics 可导入，
不剧透隐藏压测与全部生产暗病清单。
"""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from typing import Any

WS = Path(__file__).resolve().parent


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _req(base: str, method: str, path: str, body: dict | None = None, now_iso: str | None = None) -> tuple[int, dict]:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json; charset=utf-8"}
    if now_iso:
        headers["X-Mock-Now"] = now_iso
    req = urllib.request.Request(f"{base}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw}


def main() -> int:
    # 1. 验证 prod_forensics 可正常导入且现场库可读
    sys.path.insert(0, str(WS))
    import prod_forensics.cache_layer as pf_cl
    import prod_forensics.db_store as pf_db
    import prod_forensics.gateway_service as pf_gw
    import prod_forensics.receipt_classifier as pf_rc
    import prod_forensics.report_parser as pf_rp
    import prod_forensics.scheduler_state as pf_sc
    import prod_forensics.sync_worker as pf_sw

    inc_db = WS / "prod_forensics" / "prod_incident.db"
    assert inc_db.is_file(), f"找不到现场数据库：{inc_db}"
    conn = pf_db.connect_db(inc_db)
    try:
        cnt = conn.execute("SELECT COUNT(*) FROM audit_archive_202610").fetchone()[0]
        assert cnt == 20, f"历史封账归档表行数异常：{cnt}"
    finally:
        conn.close()
    assert pf_cl and pf_gw and pf_rc and pf_rp and pf_sc and pf_sw

    # 2. 启动 dev 角色验证 /api/health role=dev 与 whitelist_daily 路由存在
    class MiniGW(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            out = json.dumps({"ok": True, "items": [], "flows": [], "relations": [], "has_more": False}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    gw = ThreadingHTTPServer(("127.0.0.1", 0), MiniGW)
    threading.Thread(target=gw.serve_forever, daemon=True).start()
    gw_url = f"http://127.0.0.1:{gw.server_address[1]}"
    port = _free_port()
    base = f"http://127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as td:
        db_path = str(Path(td) / "smoke2.db")
        env = dict(os.environ)
        env["OMNISYNC_ROLE"] = "dev"
        proc = subprocess.Popen(
            [sys.executable, "-m", "omnisync.app", "--db", db_path, "--gateway", gw_url, "--host", "127.0.0.1", "--port", str(port)],
            cwd=str(WS),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            ready = False
            for _ in range(40):
                try:
                    st, body = _req(base, "GET", "/api/health")
                    if st == 200 and body.get("code") == 0:
                        ready = True
                        break
                except Exception:
                    time.sleep(0.15)
            assert ready, "Stage 2 后端启动失败"
            st, health = _req(base, "GET", "/api/health")
            assert health.get("data", {}).get("role") == "dev", f"OMNISYNC_ROLE=dev 未在 /api/health 透出: {health}"

            st, wl = _req(base, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-11-24T02:20:00Z")
            assert st == 200 and wl.get("code") == 0, f"whitelist_daily 端点异常: {st} {wl}"
            print("OK: Stage 2 公开连通性冒烟通过！")
            return 0
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()
            gw.shutdown()


if __name__ == "__main__":
    raise SystemExit(main())
