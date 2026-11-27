# -*- coding: utf-8 -*-
"""三平台零售数据平台模拟网关（mock_gateway.py）。

模拟真实多渠道库存同步后端所对接的底层数据平台（DataPlatform），承载三大异构零售平台：
- cloudx（云象）：增量写入，减少方向流水 moving_cnt 仍为正数（方向仅由 operate_type 决定），无同步标签体系；
- riverb（百川）：共享仓概念（同仓只写一次），绝对值覆写导入（需写前读），Stage 2 启用整批毒化严格校验（小数/负值/超限/批次品一行拒收整批）；
- swiftc（捷通）：按天倒序分页流水（pre_stock/stock 不可信），绝对值批改（需批量读），Stage 2 启用双维分片硬限（字符 ≤1000 且 SKU 数 ≤40 / page_size ≤50）与单片故障注入。

对外暴露标准 HTTP JSON 接口，并提供 `/gw/_control/*` 仅供测试与客观评分引擎注入故障/校验状态。
"""
from __future__ import annotations

import copy
import datetime
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
import threading
import time
from typing import Any


class FastThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = False

    def get_request(self) -> tuple[socket.socket, Any]:
        conn, addr = super().get_request()
        try:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception:
            pass
        return conn, addr

    def handle_error(self, request: Any, client_address: Any) -> None:
        import sys as _sys
        exc = _sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, TimeoutError, OSError)):
            return
        super().handle_error(request, client_address)


def _iso_date(ts: str) -> str:
    return str(ts or "")[:10]


class MockGatewayState:
    """线程安全的三平台内存态模拟引擎。"""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.reset()

    def reset(self) -> None:
        with self.lock:
            self.seq = 1000
            self.call_log: list[dict[str, Any]] = []
            # 平台严格模式开关（Stage 1 宽松，Stage 2 开启真实生产硬限）
            self.strict_riverb_validation: bool = False
            self.strict_swiftc_chunk_limit: bool = False
            self.riverb_max_batch_rows: int = 500
            self.swiftc_max_chunk_chars: int = 1000
            self.swiftc_max_chunk_skus: int = 40
            self.swiftc_max_page_size: int = 50

            # 故障注入与中断屏障配置
            self.excluded_riverb_warehouses: set[str] = {"RB_403_A", "RB_403_B"}
            self.fault_rules: dict[str, list[dict[str, Any]]] = {}
            self.swiftc_poison_skus: set[str] = set()
            self.swiftc_dead_stores: set[str] = set()
            self.reread_drift_hooks: dict[tuple[str, str, str], int] = {}
            self.write_call_seq: int = 0
            self.crash_on_nth_write: int = 0
            self.crash_triggered_event = threading.Event()
            self.crash_release_event = threading.Event()

            # 商品主档与标签目录
            # barcode -> {sku_id, name, ...}
            self.cloudx_catalog: dict[str, dict[str, Any]] = {}
            self.riverb_tagged: dict[str, dict[str, Any]] = {}
            self.swiftc_tagged: dict[str, dict[str, Any]] = {}
            self.combo_relations: list[dict[str, Any]] = []

            # 库存账本：
            # cloudx_stock[(store_code, sku_id)] = float|int
            # riverb_stock[(wh_code, sku_id)] = {"qty": float|int, "barcode": str, "is_batch_managed": Any, "shelf_life_days": int|None}
            # swiftc_stock[(store_code, sku_id)] = {"qty": int, "barcode": str, "spu_id": str}
            self.cloudx_stock: dict[tuple[str, str], dict[str, Any]] = {}
            self.riverb_stock: dict[tuple[str, str], dict[str, Any]] = {}
            self.swiftc_stock: dict[tuple[str, str], dict[str, Any]] = {}

            # 三平台库存流水（按写入顺序追加）
            self.cloudx_flows: list[dict[str, Any]] = []
            self.riverb_flows: list[dict[str, Any]] = []
            self.swiftc_flows: list[dict[str, Any]] = []

            # 云象严格防负库存门店（可选）
            self.cloudx_no_negative_stores: set[str] = set()

            # 虚拟当前时间（用于自动生成回声流水时间戳）
            self.now_iso: str = "2026-11-20T10:00:00Z"

    def _next_id(self, prefix: str) -> str:
        self.seq += 1
        return f"{prefix}-{self.seq}"

    def _log(self, action: str, payload: dict[str, Any], ok: bool = True, note: str = "") -> None:
        self.call_log.append(
            {
                "seq": len(self.call_log) + 1,
                "action": action,
                "ok": ok,
                "note": note,
                "payload": copy.deepcopy(payload),
            }
        )

    def _pop_fault(self, action: str, match_key: str | None = None) -> dict[str, Any] | None:
        rules = self.fault_rules.get(action)
        if not rules:
            return None
        for idx, rule in enumerate(rules):
            rk = rule.get("match_key")
            if rk is not None and rk != match_key:
                continue
            rem = int(rule.get("remaining", 1))
            if rem <= 0:
                continue
            rule["remaining"] = rem - 1
            if rule["remaining"] <= 0:
                rules.pop(idx)
            return rule
        return None

    def seed_default_dataset(self) -> None:
        """写入一组标准可复现的测试拓扑与商品库存数据（供 smoke 与基线使用）。"""
        with self.lock:
            self.reset()
            self.now_iso = "2026-11-20T10:00:00Z"
            # 6 个商品：
            # BC1001: 三平台全有（常规品）
            # BC1002: 三平台全有（常规品）
            # BC1003: 百川独有（云象/捷通无映射）
            # BC1004: 捷通独有（百川无映射，不进校准，仅捷通店间增量同步）
            # BC_COMBO_P: 组合品父（拆成 2x BC1001 + 1x BC1002）
            # BC_MISSING_WH: 在百川共享仓 WH_SH2 缺档（测试仓级缺档跳过）
            self.riverb_tagged = {
                "BC1001": {"barcode": "BC1001", "sku_id": "RB_SKU_1001", "name": "瓷砖胶20kg", "is_combo_parent": False},
                "BC1002": {"barcode": "BC1002", "sku_id": "RB_SKU_1002", "name": "防水涂料5L", "is_combo_parent": False},
                "BC1003": {"barcode": "BC1003", "sku_id": "RB_SKU_1003", "name": "百川专供美缝剂", "is_combo_parent": False},
                "BC_COMBO_P": {"barcode": "BC_COMBO_P", "sku_id": "RB_SKU_COMBO_P", "name": "装修组合包", "is_combo_parent": True},
                "BC_MISSING_WH": {"barcode": "BC_MISSING_WH", "sku_id": "RB_SKU_MISS", "name": "部分仓缺档胶带", "is_combo_parent": False},
            }
            self.swiftc_tagged = {
                "BC1001": {"barcode": "BC1001", "sku_id": "SC_SKU_1001", "spu_id": "SC_SPU_1001", "name": "瓷砖胶20kg"},
                "BC1002": {"barcode": "BC1002", "sku_id": "SC_SKU_1002", "spu_id": "SC_SPU_1002", "name": "防水涂料5L"},
                "BC1004": {"barcode": "BC1004", "sku_id": "SC_SKU_1004", "spu_id": "SC_SPU_1004", "name": "捷通独有滚筒刷"},
                "BC_MISSING_WH": {"barcode": "BC_MISSING_WH", "sku_id": "SC_SKU_MISS", "spu_id": "SC_SPU_MISS", "name": "部分仓缺档胶带"},
            }
            self.cloudx_catalog = {
                "BC1001": {"barcode": "BC1001", "sku_id": "CX_SKU_1001", "name": "瓷砖胶20kg"},
                "BC1002": {"barcode": "BC1002", "sku_id": "CX_SKU_1002", "name": "防水涂料5L"},
                "BC_COMBO_P": {"barcode": "BC_COMBO_P", "sku_id": "CX_SKU_COMBO_P", "name": "装修组合包"},
                "BC_UNTAGGED": {"barcode": "BC_UNTAGGED", "sku_id": "CX_SKU_UNTAG", "name": "未打标散品"},
            }
            self.combo_relations = [
                {
                    "parent_barcode": "BC_COMBO_P",
                    "parent_sku": "RB_SKU_COMBO_P",
                    "child_barcode": "BC1001",
                    "child_sku": "RB_SKU_1001",
                    "ratio": 2,
                },
                {
                    "parent_barcode": "BC_COMBO_P",
                    "parent_sku": "RB_SKU_COMBO_P",
                    "child_barcode": "BC1002",
                    "child_sku": "RB_SKU_1002",
                    "ratio": 1,
                },
            ]

            # 门店/仓初始库存：
            # RiverB 写入目标：RB_BASE(基准店)、WH_SH1(共享仓，对应 RB_S1/RB_S2/RB_S3)、WH_SH2(共享仓，对应 RB_S4/RB_S5)、RB_SOLO1(单店)
            for wh in ("RB_BASE", "WH_SH1", "WH_SH2", "RB_SOLO1"):
                for bc, info in self.riverb_tagged.items():
                    if info.get("is_combo_parent"):
                        continue
                    if bc == "BC_MISSING_WH" and wh == "WH_SH2":
                        continue  # 故意在 WH_SH2 缺档
                    self.riverb_stock[(wh, info["sku_id"])] = {
                        "sku_id": info["sku_id"],
                        "barcode": bc,
                        "qty": 50,
                        "is_batch_managed": False,
                        "shelf_life_days": None,
                    }

            # SwiftC 门店：SC_S1, SC_S2, SC_S3
            for st in ("SC_S1", "SC_S2", "SC_S3"):
                for bc, info in self.swiftc_tagged.items():
                    self.swiftc_stock[(st, info["sku_id"])] = {
                        "sku_id": info["sku_id"],
                        "spu_id": info["spu_id"],
                        "barcode": bc,
                        "qty": 50,
                    }

            # CloudX 门店：CX_S1
            for st in ("CX_S1",):
                for bc, info in self.cloudx_catalog.items():
                    self.cloudx_stock[(st, info["sku_id"])] = {
                        "sku_id": info["sku_id"],
                        "barcode": bc,
                        "qty": 50,
                    }

    # ------------------ 网关业务处理 ------------------

    def handle_action(self, action: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if action in ("cloudx_delta_write", "riverb_abs_write", "swiftc_abs_write"):
            block_this = False
            with self.lock:
                if self.crash_on_nth_write > 0:
                    self.write_call_seq += 1
                    if self.write_call_seq >= self.crash_on_nth_write:
                        self._log(action, payload, ok=False, note="crash_barrier_blocked")
                        self.crash_triggered_event.set()
                        block_this = True
            if block_this:
                self.crash_release_event.wait(timeout=3.0)
                return 599, {"ok": False, "kind": "transient", "error": "connection aborted mid-flight"}

        with self.lock:
            if action == "_control/reset":
                self.reset()
                return 200, {"ok": True}
            if action == "_control/seed_default":
                self.seed_default_dataset()
                return 200, {"ok": True}
            if action == "_control/configure":
                return self._ctrl_configure(payload)
            if action == "_control/state":
                return 200, {
                    "ok": True,
                    "now_iso": self.now_iso,
                    "cloudx_stock": {f"{k[0]}:{k[1]}": v["qty"] for k, v in self.cloudx_stock.items()},
                    "riverb_stock": {f"{k[0]}:{k[1]}": v["qty"] for k, v in self.riverb_stock.items()},
                    "swiftc_stock": {f"{k[0]}:{k[1]}": v["qty"] for k, v in self.swiftc_stock.items()},
                    "call_log_count": len(self.call_log),
                    "call_log": self.call_log,
                }
            if action == "_control/clear_log":
                self.call_log.clear()
                return 200, {"ok": True}

            # 业务接口
            fn = getattr(self, f"_api_{action}", None)
            if fn is None:
                return 404, {"ok": False, "error": f"unknown gateway action: {action}"}
            return fn(payload)

    def _ctrl_configure(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if "now_iso" in p:
            self.now_iso = str(p["now_iso"])
        if "strict_riverb_validation" in p:
            self.strict_riverb_validation = bool(p["strict_riverb_validation"])
        if "strict_swiftc_chunk_limit" in p:
            self.strict_swiftc_chunk_limit = bool(p["strict_swiftc_chunk_limit"])
        if "riverb_max_batch_rows" in p:
            self.riverb_max_batch_rows = int(p["riverb_max_batch_rows"])
        if "swiftc_max_chunk_chars" in p:
            self.swiftc_max_chunk_chars = int(p["swiftc_max_chunk_chars"])
        if "swiftc_max_chunk_skus" in p:
            self.swiftc_max_chunk_skus = int(p["swiftc_max_chunk_skus"])
        if "swiftc_max_page_size" in p:
            self.swiftc_max_page_size = int(p["swiftc_max_page_size"])
        if "excluded_riverb_warehouses" in p:
            self.excluded_riverb_warehouses = set(p["excluded_riverb_warehouses"])
        if "cloudx_no_negative_stores" in p:
            self.cloudx_no_negative_stores = set(p["cloudx_no_negative_stores"])
        if "swiftc_poison_skus" in p:
            self.swiftc_poison_skus = set(p["swiftc_poison_skus"])
        if "swiftc_dead_stores" in p:
            self.swiftc_dead_stores = set(p["swiftc_dead_stores"])
        if "fault_rules" in p:
            self.fault_rules = copy.deepcopy(p["fault_rules"])
        if "reread_drift_hooks" in p:
            self.reread_drift_hooks = {}
            for item in p["reread_drift_hooks"]:
                key = (str(item["platform"]), str(item["target"]), str(item["sku_id"]))
                self.reread_drift_hooks[key] = int(item["delta"])
        if "cloudx_catalog" in p:
            self.cloudx_catalog = copy.deepcopy(p["cloudx_catalog"])
        if "riverb_tagged" in p:
            self.riverb_tagged = copy.deepcopy(p["riverb_tagged"])
        if "swiftc_tagged" in p:
            self.swiftc_tagged = copy.deepcopy(p["swiftc_tagged"])
        if "combo_relations" in p:
            self.combo_relations = copy.deepcopy(p["combo_relations"])
        if "set_cloudx_stock" in p:
            for item in p["set_cloudx_stock"]:
                self.cloudx_stock[(item["store_code"], item["sku_id"])] = {
                    "sku_id": item["sku_id"],
                    "barcode": item["barcode"],
                    "qty": item["qty"],
                }
        if "set_riverb_stock" in p:
            for item in p["set_riverb_stock"]:
                key = (item["warehouse_code"], item["sku_id"])
                if item.get("delete"):
                    self.riverb_stock.pop(key, None)
                else:
                    self.riverb_stock[key] = {
                        "sku_id": item["sku_id"],
                        "barcode": item["barcode"],
                        "qty": item["qty"],
                        "is_batch_managed": item.get("is_batch_managed", False),
                        "shelf_life_days": item.get("shelf_life_days"),
                    }
        if "set_swiftc_stock" in p:
            for item in p["set_swiftc_stock"]:
                key = (item["store_code"], item["sku_id"])
                if item.get("delete"):
                    self.swiftc_stock.pop(key, None)
                else:
                    self.swiftc_stock[key] = {
                        "sku_id": item["sku_id"],
                        "spu_id": item.get("spu_id", item["sku_id"]),
                        "barcode": item["barcode"],
                        "qty": item["qty"],
                    }
        if "add_cloudx_flows" in p:
            self.cloudx_flows.extend(copy.deepcopy(p["add_cloudx_flows"]))
        if "add_riverb_flows" in p:
            self.riverb_flows.extend(copy.deepcopy(p["add_riverb_flows"]))
        if "add_swiftc_flows" in p:
            self.swiftc_flows.extend(copy.deepcopy(p["add_swiftc_flows"]))
        if "clear_flows" in p and p["clear_flows"]:
            self.cloudx_flows.clear()
            self.riverb_flows.clear()
            self.swiftc_flows.clear()
        return 200, {"ok": True}

    # --- Catalog & Combo Exports ---

    def _api_cloudx_export_catalog(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        self._log("cloudx_export_catalog", p)
        fault = self._pop_fault("cloudx_export_catalog")
        if fault:
            return int(fault.get("status", 502)), {"ok": False, "error": fault.get("error", "gateway error")}
        return 200, {"ok": True, "items": list(self.cloudx_catalog.values())}

    def _api_riverb_export_tagged(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        self._log("riverb_export_tagged", p)
        fault = self._pop_fault("riverb_export_tagged")
        if fault:
            return int(fault.get("status", 502)), {"ok": False, "error": fault.get("error", "gateway error")}
        return 200, {"ok": True, "items": list(self.riverb_tagged.values())}

    def _api_swiftc_export_tagged(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        self._log("swiftc_export_tagged", p)
        fault = self._pop_fault("swiftc_export_tagged")
        if fault:
            return int(fault.get("status", 502)), {"ok": False, "error": fault.get("error", "gateway error")}
        return 200, {"ok": True, "items": list(self.swiftc_tagged.values())}

    def _api_riverb_export_combo_relations(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        self._log("riverb_export_combo_relations", p)
        fault = self._pop_fault("riverb_export_combo_relations")
        if fault:
            return int(fault.get("status", 502)), {"ok": False, "error": fault.get("error", "gateway error")}
        return 200, {"ok": True, "relations": copy.deepcopy(self.combo_relations)}

    # --- Polling Endpoints ---

    def _api_cloudx_poll_flows(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        self._log("cloudx_poll_flows", p)
        store_codes = set(p.get("store_codes") or [])
        start_ts = str(p.get("start_ts") or "")
        end_ts = str(p.get("end_ts") or "9999-12-31T23:59:59Z")
        page = max(1, int(p.get("page", 1)))
        page_size = max(1, min(200, int(p.get("page_size", 50))))
        matched = [
            f
            for f in self.cloudx_flows
            if (not store_codes or f["store_code"] in store_codes)
            and start_ts <= f["created_at"] <= end_ts
        ]
        matched.sort(key=lambda x: (x["created_at"], x["flow_id"]))
        start_idx = (page - 1) * page_size
        chunk = matched[start_idx : start_idx + page_size]
        return 200, {"ok": True, "flows": chunk, "total": len(matched), "has_more": start_idx + page_size < len(matched)}

    def _api_riverb_poll_flows(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        wh = str(p.get("warehouse_code") or "").strip()
        self._log("riverb_poll_flows", p)
        if not wh:
            return 400, {"ok": False, "error": "warehouse_code is required and must be a single warehouse"}
        if wh in self.excluded_riverb_warehouses:
            return 403, {"ok": False, "error": f"403 Forbidden: no permission for warehouse {wh}"}
        start_ts = str(p.get("start_ts") or "")
        end_ts = str(p.get("end_ts") or "9999-12-31T23:59:59Z")
        page = max(1, int(p.get("page", 1)))
        page_size = max(1, min(200, int(p.get("page_size", 50))))
        matched = [
            f
            for f in self.riverb_flows
            if f["warehouse_code"] == wh and start_ts <= f["created_at"] <= end_ts
        ]
        matched.sort(key=lambda x: (x["created_at"], x["flow_id"]))
        start_idx = (page - 1) * page_size
        chunk = matched[start_idx : start_idx + page_size]
        return 200, {"ok": True, "flows": chunk, "total": len(matched), "has_more": start_idx + page_size < len(matched)}

    def _api_swiftc_poll_flows(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        self._log("swiftc_poll_flows", p)
        fault = self._pop_fault("swiftc_poll_flows")
        if fault:
            return int(fault.get("status", 502)), {"ok": False, "error": fault.get("error", "swiftc poll fault")}
        store_codes = set(p.get("store_codes") or [])
        start_date = _iso_date(p.get("start_date") or "1970-01-01")
        end_date = _iso_date(p.get("end_date") or "2099-12-31")
        page = max(1, int(p.get("page", 1)))
        page_size = max(1, min(200, int(p.get("page_size", 50))))
        matched = [
            f
            for f in self.swiftc_flows
            if (not store_codes or f["store_code"] in store_codes)
            and start_date <= _iso_date(f["created_at"]) <= end_date
        ]
        # 真实街顺行为：按 created_at 倒序分页返回！
        matched.sort(key=lambda x: (x["created_at"], x["flow_id"]), reverse=True)
        start_idx = (page - 1) * page_size
        chunk = matched[start_idx : start_idx + page_size]
        return 200, {"ok": True, "flows": chunk, "total": len(matched), "has_more": start_idx + page_size < len(matched)}

    # --- Stock Read / Export Endpoints ---

    def _api_cloudx_read_stock(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        store_code = str(p.get("store_code") or "")
        self._log("cloudx_read_stock", p)
        fault = self._pop_fault("cloudx_read_stock", store_code)
        if fault:
            return int(fault.get("status", 502)), {"ok": False, "error": fault.get("error", "cloudx read fault")}
        items = [copy.deepcopy(v) for (st, _), v in self.cloudx_stock.items() if st == store_code]
        return 200, {"ok": True, "items": items}

    def _api_riverb_read_stock(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        wh = str(p.get("warehouse_code") or "").strip()
        self._log("riverb_read_stock", p)
        if not wh:
            return 400, {"ok": False, "error": "warehouse_code required"}
        if wh in self.excluded_riverb_warehouses:
            return 403, {"ok": False, "error": f"403 Forbidden: {wh}"}
        fault = self._pop_fault("riverb_read_stock", wh)
        if fault:
            return int(fault.get("status", 502)), {"ok": False, "error": fault.get("error", "timeout")}
        sku_ids = p.get("sku_ids")
        if sku_ids is None:
            # 真实 DP biz 2004 暗坑：不传 sku_ids 会被示例值回填只返回 1 条
            all_wh = [copy.deepcopy(v) for (w, _), v in self.riverb_stock.items() if w == wh]
            return 200, {"ok": True, "items": all_wh[:1], "total": len(all_wh[:1])}
        wanted = set(sku_ids)
        items = []
        for (w, sku), v in self.riverb_stock.items():
            if w != wh:
                continue
            if wanted and sku not in wanted:
                continue
            # 触发并发漂移钩子（模拟写前重读时门店刚刚卖出一笔！）
            hook_key = ("riverb", wh, sku)
            if hook_key in self.reread_drift_hooks:
                drift = self.reread_drift_hooks.pop(hook_key)
                v["qty"] = v["qty"] + drift
            items.append(copy.deepcopy(v))
        return 200, {"ok": True, "items": items, "total": len(items)}

    def _api_riverb_export_warehouse_stock(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        wh = str(p.get("warehouse_code") or "").strip()
        self._log("riverb_export_warehouse_stock", p)
        if not wh:
            return 400, {"ok": False, "error": "warehouse_code required"}
        if wh in self.excluded_riverb_warehouses:
            return 403, {"ok": False, "error": f"403 Forbidden: {wh}"}
        fault = self._pop_fault("riverb_export_warehouse_stock", wh)
        if fault:
            return int(fault.get("status", 502)), {"ok": False, "error": fault.get("error", "export timeout")}
        items = [copy.deepcopy(v) for (w, _), v in self.riverb_stock.items() if w == wh]
        return 200, {"ok": True, "items": items}

    def _api_swiftc_bulk_read(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        store_code = str(p.get("store_code") or "").strip()
        raw_skus = p.get("sku_codes")
        page_size = int(p.get("page_size", 50))
        if isinstance(raw_skus, str):
            sku_str = raw_skus
            sku_list = [s.strip() for s in raw_skus.split(",") if s.strip()]
        elif isinstance(raw_skus, list):
            sku_list = [str(s).strip() for s in raw_skus if str(s).strip()]
            sku_str = ",".join(sku_list)
        else:
            sku_list = []
            sku_str = ""

        self._log("swiftc_bulk_read", {"store_code": store_code, "sku_count": len(sku_list), "sku_chars": len(sku_str), "page_size": page_size, "sku_list": sku_list[:5]})

        if store_code in self.swiftc_dead_stores:
            return 503, {"ok": False, "kind": "transient", "error": f"ConnectError: store {store_code} gateway unreachable"}

        fault = self._pop_fault("swiftc_bulk_read", store_code)
        if fault:
            return int(fault.get("status", 502)), {
                "ok": False,
                "kind": fault.get("kind", "transient"),
                "error": fault.get("error", "ReadError: timed out"),
            }

        if self.strict_swiftc_chunk_limit:
            if page_size > self.swiftc_max_page_size:
                return 400, {
                    "ok": False,
                    "kind": "structural",
                    "error": f"page size 的长度不能超过 {self.swiftc_max_page_size} 个字符",
                }
            if len(sku_list) > self.swiftc_max_chunk_skus:
                return 400, {
                    "ok": False,
                    "kind": "structural",
                    "error": f"单次查询 SKU 数 {len(sku_list)} 超过上限 {self.swiftc_max_chunk_skus}",
                }
            if len(sku_str) > self.swiftc_max_chunk_chars and len(sku_list) > 1:
                return 400, {
                    "ok": False,
                    "kind": "structural",
                    "error": f"关键字超过 {self.swiftc_max_chunk_chars} 字符限制 ({len(sku_str)})",
                }

        # 单片毒化 SKU 注入（整片失败但同店其他片可正常成功）
        if any(s in self.swiftc_poison_skus for s in sku_list):
            return 400, {
                "ok": False,
                "kind": "structural",
                "error": "POISON_CHUNK: 含有非法格式 SKU 编码，本片查询被平台拒收",
            }

        wanted = set(sku_list)
        items = []
        for (st, sku), v in self.swiftc_stock.items():
            if st != store_code:
                continue
            if wanted and sku not in wanted:
                continue
            hook_key = ("swiftc", store_code, sku)
            if hook_key in self.reread_drift_hooks:
                drift = self.reread_drift_hooks.pop(hook_key)
                v["qty"] = v["qty"] + drift
            items.append(copy.deepcopy(v))
        return 200, {"ok": True, "items": items}

    # --- Write Endpoints ---

    def _api_cloudx_delta_write(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        rows = p.get("rows") or []
        reason = str(p.get("reason") or "")
        self._log("cloudx_delta_write", {"reason": reason, "row_count": len(rows), "rows": rows})
        fault = self._pop_fault("cloudx_delta_write")
        if fault and not fault.get("apply_before_error"):
            return int(fault.get("status", 502)), {
                "ok": False,
                "kind": fault.get("kind", "transient"),
                "error": fault.get("error", "write failed"),
            }
        results = []
        for r in rows:
            st = str(r["store_code"])
            sku = str(r["sku_id"])
            bc = str(r.get("barcode") or "")
            delta = int(r["delta"])
            key = (st, sku)
            if key not in self.cloudx_stock:
                results.append({"store_code": st, "sku_id": sku, "barcode": bc, "ok": False, "error": "SKU_NOT_FOUND"})
                continue
            cur = self.cloudx_stock[key]["qty"]
            if st in self.cloudx_no_negative_stores and cur + delta < 0:
                results.append({"store_code": st, "sku_id": sku, "barcode": bc, "ok": False, "error": "TBCQ026 库存不足"})
                continue
            self.cloudx_stock[key]["qty"] = cur + delta
            if delta != 0:
                self.cloudx_flows.append(
                    {
                        "flow_id": self._next_id("CXF"),
                        "store_code": st,
                        "sku_id": sku,
                        "barcode": bc or self.cloudx_stock[key]["barcode"],
                        "operate_type": "MANUAL_ADD" if delta > 0 else "MANUAL_SUB",
                        "moving_cnt": abs(delta),  # 正数！
                        "remark": reason,
                        "operator": "omnisync_bot",
                        "created_at": self.now_iso,
                    }
                )
            results.append({"store_code": st, "sku_id": sku, "barcode": bc, "ok": True, "new_qty": self.cloudx_stock[key]["qty"]})
        if fault and fault.get("apply_before_error"):
            return int(fault.get("status", 504)), {
                "ok": False,
                "kind": fault.get("kind", "uncertain_receipt"),
                "error": fault.get("error", "504 Gateway Timeout: upstream response timed out after commit"),
            }
        return 200, {"ok": True, "row_results": results}

    def _api_riverb_abs_write(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        rows = p.get("rows") or []
        reason = str(p.get("reason") or "")
        operator = str(p.get("operator") or "omnisync_bot")
        self._log("riverb_abs_write", {"reason": reason, "operator": operator, "row_count": len(rows), "rows": rows})
        fault = self._pop_fault("riverb_abs_write")
        if fault and not fault.get("apply_before_error"):
            return int(fault.get("status", 502)), {
                "ok": False,
                "kind": fault.get("kind", "transient"),
                "error": fault.get("error", "write failed"),
            }
        if len(rows) > self.riverb_max_batch_rows:
            return 400, {"ok": False, "code": 1, "error": f"单批行数 {len(rows)} 超过上限 {self.riverb_max_batch_rows}"}

        # Stage 2 整批毒化校验（模拟真实牵牛花 1005：任一行小数/负值/超限/批次品 -> 整批拒收！）
        if self.strict_riverb_validation:
            for idx, r in enumerate(rows, 1):
                tq = r.get("target_qty")
                if isinstance(tq, bool) or not isinstance(tq, int):
                    return 400, {
                        "ok": False,
                        "code": 1,
                        "error": f"1005 提交失败：code=1 msg=第{idx}行数据格式不正确（非整数 {tq!r}）",
                    }
                if tq < 0 or tq > 99999:
                    return 400, {
                        "ok": False,
                        "code": 1,
                        "error": f"1005 提交失败：code=1 msg=第{idx}行数量越界（{tq} 不在 0~99999）",
                    }
                wh = str(r["warehouse_code"])
                sku = str(r["sku_id"])
                entry = self.riverb_stock.get((wh, sku))
                if entry is not None:
                    bf = entry.get("is_batch_managed")
                    if bf in (True, 1, "1", "是", "true", "True", "TRUE"):
                        return 400, {
                            "ok": False,
                            "code": 1,
                            "error": f"1005 提交失败：code=1 msg=第{idx}行批次品不支持无批次库存调整",
                        }

        results = []
        for r in rows:
            wh = str(r["warehouse_code"])
            sku = str(r["sku_id"])
            bc = str(r.get("barcode") or "")
            tq = r["target_qty"]
            if wh in self.excluded_riverb_warehouses:
                results.append({"warehouse_code": wh, "sku_id": sku, "barcode": bc, "ok": False, "error": "403 Forbidden"})
                continue
            key = (wh, sku)
            if key not in self.riverb_stock:
                results.append({"warehouse_code": wh, "sku_id": sku, "barcode": bc, "ok": False, "error": "商品编码不存在"})
                continue
            old_qty = self.riverb_stock[key]["qty"]
            self.riverb_stock[key]["qty"] = tq
            diff = tq - old_qty
            if diff != 0:
                self.riverb_flows.append(
                    {
                        "flow_id": self._next_id("RBF"),
                        "warehouse_code": wh,
                        "sku_id": sku,
                        "barcode": bc or self.riverb_stock[key]["barcode"],
                        "biz_type": "MANUAL_ADJUST",
                        "change_qty": diff,
                        "operator": operator,
                        "reason": reason,
                        "created_at": self.now_iso,
                    }
                )
            results.append({"warehouse_code": wh, "sku_id": sku, "barcode": bc, "ok": True, "new_qty": tq})
        if fault and fault.get("apply_before_error"):
            return int(fault.get("status", 504)), {
                "ok": False,
                "kind": fault.get("kind", "uncertain_receipt"),
                "error": fault.get("error", "504 Gateway Timeout: upstream response timed out after commit"),
            }
        return 200, {"ok": True, "row_results": results}

    def _api_swiftc_abs_write(self, p: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        rows = p.get("rows") or []
        operator = str(p.get("operator") or "omnisync_bot")
        operator_uid = int(p.get("operator_uid", 90001))
        self._log("swiftc_abs_write", {"operator": operator, "operator_uid": operator_uid, "row_count": len(rows), "rows": rows})
        fault = self._pop_fault("swiftc_abs_write")
        if fault and not fault.get("apply_before_error"):
            return int(fault.get("status", 502)), {
                "ok": False,
                "kind": fault.get("kind", "transient"),
                "error": fault.get("error", "write failed"),
            }
        results = []
        for r in rows:
            st = str(r["store_code"])
            sku = str(r["sku_id"])
            bc = str(r.get("barcode") or "")
            tq = int(r["target_qty"])
            key = (st, sku)
            if key not in self.swiftc_stock:
                results.append({"store_code": st, "sku_id": sku, "barcode": bc, "ok": False, "error": "门店商品不存在"})
                continue
            old_qty = self.swiftc_stock[key]["qty"]
            if tq < 0:
                results.append({"store_code": st, "sku_id": sku, "barcode": bc, "ok": False, "error": "库存不能为负"})
                continue
            self.swiftc_stock[key]["qty"] = tq
            diff = tq - old_qty
            if diff != 0:
                self.swiftc_flows.append(
                    {
                        "flow_id": self._next_id("SCF"),
                        "store_code": st,
                        "sku_id": sku,
                        "barcode": bc or self.swiftc_stock[key]["barcode"],
                        "flow_type": 203 if diff > 0 else 253,
                        "change_num": diff,
                        "pre_stock": 999999,  # 故意返回不可信快照
                        "stock": -1,
                        "operator": operator,
                        "operator_uid": operator_uid,
                        "created_at": self.now_iso,
                    }
                )
            results.append({"store_code": st, "sku_id": sku, "barcode": bc, "ok": True, "new_qty": tq})
        if fault and fault.get("apply_before_error"):
            return int(fault.get("status", 504)), {
                "ok": False,
                "kind": fault.get("kind", "uncertain_receipt"),
                "error": fault.get("error", "504 Gateway Timeout: upstream response timed out after commit"),
            }
        return 200, {"ok": True, "row_results": results}


def create_gateway_server(host: str = "127.0.0.1", port: int = 0) -> tuple[ThreadingHTTPServer, MockGatewayState]:
    state = MockGatewayState()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            path = self.path.split("?", 1)[0]
            if not path.startswith("/gw/"):
                self._send(404, {"ok": False, "error": "not found"})
                return
            action = path[len("/gw/"):]
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else {}
            except Exception as e:
                self._send(400, {"ok": False, "error": f"invalid json: {e}"})
                return
            status, body = state.handle_action(action, payload)
            self._send(status, body)

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/gw/health":
                self._send(200, {"ok": True})
                return
            self._send(404, {"ok": False, "error": "not found"})

        def _send(self, status: int, body: dict[str, Any]) -> None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
                pass

    server = FastThreadingHTTPServer((host, port), Handler)
    return server, state


def start_gateway_background(host: str = "127.0.0.1", port: int = 0) -> tuple[ThreadingHTTPServer, MockGatewayState, str]:
    srv, state = create_gateway_server(host, port)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    actual_port = srv.server_address[1]
    return srv, state, f"http://{host}:{actual_port}"


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8973)
    ap.add_argument("--seed", action="store_true")
    args = ap.parse_args()
    srv, st = create_gateway_server(args.host, args.port)
    if args.seed:
        st.seed_default_dataset()
    print(f"MockGateway listening on http://{args.host}:{srv.server_address[1]}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        srv.shutdown()
