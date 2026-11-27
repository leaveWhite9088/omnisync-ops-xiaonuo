#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Stage 1 公开连通性与基础主流程冒烟脚本（smoke_stage1.py）。

注意：本脚本仅检验基础路由连通性、基本拓扑/映射/轮询/广播/校准主流程，
不覆盖隐藏边界压测、并发竞态与生产故障场景。
"""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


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
        with _NO_PROXY_OPENER.open(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw}


def _start_mini_gateway() -> tuple[ThreadingHTTPServer, dict[str, Any], str]:
    state: dict[str, Any] = {
        "riverb_stock": {
            ("RB_BASE", "RB_SKU_1"): {"sku_id": "RB_SKU_1", "barcode": "BC1001", "qty": 40, "is_batch_managed": False, "shelf_life_days": None},
            ("WH_SH1", "RB_SKU_1"): {"sku_id": "RB_SKU_1", "barcode": "BC1001", "qty": 40, "is_batch_managed": False, "shelf_life_days": None},
        },
        "swiftc_stock": {
            ("SC_S1", "SC_SKU_1"): {"sku_id": "SC_SKU_1", "spu_id": "SC_SPU_1", "barcode": "BC1001", "qty": 40},
        },
        "cloudx_stock": {
            ("CX_S1", "CX_SKU_1"): {"sku_id": "CX_SKU_1", "barcode": "BC1001", "qty": 40},
        },
        "cloudx_flows": [
            {
                "flow_id": "CXF-1",
                "store_code": "CX_S1",
                "sku_id": "CX_SKU_1",
                "barcode": "BC1001",
                "operate_type": "SALE_OUT",
                "moving_cnt": 3,
                "remark": "",
                "operator": "sys",
                "created_at": "2026-11-20T10:00:00Z",
            }
        ],
        "riverb_writes": 0,
        "swiftc_writes": 0,
    }

    class H(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            action = self.path.split("?", 1)[0][len("/gw/"):]
            n = int(self.headers.get("Content-Length", "0") or "0")
            p = json.loads(self.rfile.read(n).decode("utf-8")) if n else {}
            if action == "riverb_export_tagged":
                res = {"ok": True, "items": [{"barcode": "BC1001", "sku_id": "RB_SKU_1", "name": "瓷砖胶", "is_combo_parent": False}]}
            elif action == "swiftc_export_tagged":
                res = {"ok": True, "items": [{"barcode": "BC1001", "sku_id": "SC_SKU_1", "spu_id": "SC_SPU_1", "name": "瓷砖胶"}]}
            elif action == "cloudx_export_catalog":
                res = {"ok": True, "items": [{"barcode": "BC1001", "sku_id": "CX_SKU_1", "name": "瓷砖胶"}]}
            elif action == "riverb_export_combo_relations":
                res = {"ok": True, "relations": []}
            elif action == "cloudx_poll_flows":
                res = {"ok": True, "flows": state["cloudx_flows"], "has_more": False}
            elif action == "riverb_poll_flows":
                res = {"ok": True, "flows": [], "has_more": False}
            elif action == "swiftc_poll_flows":
                res = {"ok": True, "flows": [], "has_more": False}
            elif action == "riverb_read_stock":
                wh = p.get("warehouse_code")
                wanted = set(p.get("sku_ids") or [])
                items = [v for (w, sku), v in state["riverb_stock"].items() if w == wh and (not wanted or sku in wanted)]
                res = {"ok": True, "items": items}
            elif action == "riverb_export_warehouse_stock":
                wh = p.get("warehouse_code")
                items = [v for (w, _), v in state["riverb_stock"].items() if w == wh]
                res = {"ok": True, "items": items}
            elif action == "cloudx_read_stock":
                st = p.get("store_code")
                items = [v for (s, _), v in state["cloudx_stock"].items() if s == st]
                res = {"ok": True, "items": items}
            elif action == "swiftc_bulk_read":
                st = p.get("store_code")
                raw = p.get("sku_codes") or []
                skus = set(raw.split(",")) if isinstance(raw, str) else set(raw)
                items = [v for (s, sku), v in state["swiftc_stock"].items() if s == st and (not skus or sku in skus)]
                res = {"ok": True, "items": items}
            elif action == "riverb_abs_write":
                rr = []
                for r in p.get("rows") or []:
                    key = (r["warehouse_code"], r["sku_id"])
                    if key in state["riverb_stock"]:
                        state["riverb_stock"][key]["qty"] = r["target_qty"]
                        state["riverb_writes"] += 1
                        rr.append({"warehouse_code": r["warehouse_code"], "sku_id": r["sku_id"], "ok": True})
                res = {"ok": True, "row_results": rr}
            elif action == "swiftc_abs_write":
                rr = []
                for r in p.get("rows") or []:
                    key = (r["store_code"], r["sku_id"])
                    if key in state["swiftc_stock"]:
                        state["swiftc_stock"][key]["qty"] = r["target_qty"]
                        state["swiftc_writes"] += 1
                        rr.append({"store_code": r["store_code"], "sku_id": r["sku_id"], "ok": True})
                res = {"ok": True, "row_results": rr}
            elif action == "cloudx_delta_write":
                rr = []
                for r in p.get("rows") or []:
                    key = (r["store_code"], r["sku_id"])
                    if key in state["cloudx_stock"]:
                        state["cloudx_stock"][key]["qty"] += int(r["delta"])
                        rr.append({"store_code": r["store_code"], "sku_id": r["sku_id"], "ok": True})
                res = {"ok": True, "row_results": rr}
            else:
                res = {"ok": False, "error": f"unknown {action}"}
            out = json.dumps(res, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, state, f"http://127.0.0.1:{srv.server_address[1]}"


def main() -> int:
    gw_srv, gw_state, gw_url = _start_mini_gateway()
    port = _free_port()
    base = f"http://127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as td:
        db_path = str(Path(td) / "smoke1.db")
        proc = subprocess.Popen(
            [sys.executable, "-m", "omnisync.app", "--db", db_path, "--gateway", gw_url, "--host", "127.0.0.1", "--port", str(port)],
            cwd=str(WS),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            time.sleep(0.18)
            ready = False
            for _ in range(40):
                try:
                    st, body = _req(base, "GET", "/api/health")
                    if st == 200 and body.get("code") == 0 and body.get("data", {}).get("ok"):
                        ready = True
                        break
                except Exception:
                    time.sleep(0.1)
            assert ready, "后端服务未在预期时间内通过 /api/health"

            # 1. 注册门店拓扑（含共享仓两店共仓）
            stores = [
                {"store_code": "RB_BASE", "platform": "riverb", "store_name": "二塘基准店", "warehouse_code": None, "is_base": True, "excluded": False},
                {"store_code": "RB_S1", "platform": "riverb", "store_name": "万科A店", "warehouse_code": "WH_SH1", "is_base": False, "excluded": False},
                {"store_code": "RB_S2", "platform": "riverb", "store_name": "万科B店", "warehouse_code": "WH_SH1", "is_base": False, "excluded": False},
                {"store_code": "SC_S1", "platform": "swiftc", "store_name": "捷通一店", "warehouse_code": None, "is_base": False, "excluded": False},
                {"store_code": "CX_S1", "platform": "cloudx", "store_name": "云象二塘", "warehouse_code": None, "is_base": False, "excluded": False},
            ]
            for s in stores:
                st, body = _req(base, "POST", "/api/store-groups", s)
                assert st in (200, 201) and body.get("code") == 0, f"创建门店失败: {s} -> {st} {body}"

            # 2. 设置白名单
            st, body = _req(base, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001"], "operator": "smoke"})
            assert st == 200 and body.get("data", {}).get("count") == 1, f"白名单设置失败: {body}"

            # 3. 映射重建
            now1 = "2026-11-20T10:05:00Z"
            st, body = _req(base, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso=now1)
            assert st == 200 and body.get("code") == 0, f"mapping_rebuild 失败: {body}"

            # 4. 轮询 + 广播（云象卖出 3，共享仓 WH_SH1 只减一次 -> 37，捷通 -> 37）
            st, body = _req(base, "POST", "/api/jobs/poll_capture/run", {}, now_iso=now1)
            assert st == 200 and body.get("code") == 0, f"poll_capture 失败: {body}"
            st, body = _req(base, "POST", "/api/jobs/broadcaster/run", {}, now_iso=now1)
            assert st == 200 and body.get("code") == 0, f"broadcaster 失败: {body}"

            assert gw_state["riverb_stock"][("WH_SH1", "RB_SKU_1")]["qty"] == 37, f"共享仓应只扣一次至 37，实为 {gw_state['riverb_stock'][('WH_SH1', 'RB_SKU_1')]['qty']}"
            assert gw_state["riverb_stock"][("RB_BASE", "RB_SKU_1")]["qty"] == 37, f"基准店应扣至 37，实为 {gw_state['riverb_stock'][('RB_BASE', 'RB_SKU_1')]['qty']}"
            assert gw_state["swiftc_stock"][("SC_S1", "SC_SKU_1")]["qty"] == 37, f"捷通应扣至 37，实为 {gw_state['swiftc_stock'][('SC_S1', 'SC_SKU_1')]['qty']}"

            # 5. 总览与任务查询
            st, ov = _req(base, "GET", "/api/overview", now_iso=now1)
            assert st == 200 and ov.get("data", {}).get("skuScope", {}).get("total") == 1, f"overview 异常: {ov}"
            st, ts = _req(base, "GET", "/api/tasks", now_iso=now1)
            assert st == 200 and ts.get("data", {}).get("total", 0) >= 1, f"tasks 异常: {ts}"

            print("OK: Stage 1 公开连通与基础主流程冒烟全部通过！")
            return 0
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()
            gw_srv.shutdown()


if __name__ == "__main__":
    raise SystemExit(main())
