# -*- coding: utf-8 -*-
"""数据平台网关客户端 SDK（gateway_sdk.py）。

选手后端通过本客户端与三平台数据网关通信（云象 cloudx / 百川 riverb / 捷通 swiftc）。
仅使用 Python 标准库 urllib.request。选手可自由扩展超时、连接复用或错误包装，但请勿改动接口路由与请求体契约。
"""
from __future__ import annotations

import http.client
import json
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class GatewayError(RuntimeError):
    """网关 HTTP 或业务错误。"""

    def __init__(self, status: int, message: str, *, kind: str = "unknown", payload: dict[str, Any] | None = None):
        super().__init__(message)
        self.status = int(status)
        self.message = str(message)
        self.kind = str(kind or "unknown")
        self.payload = payload or {}


class GatewayClient:
    """面向 OmniSync 后端的轻量级数据平台网关客户端（内置线程本地 HTTP/1.1 连接复用）。"""

    def __init__(self, base_url: str, timeout: float = 15.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = float(timeout)
        parsed = urllib.parse.urlparse(self.base_url)
        self._host = parsed.hostname or "127.0.0.1"
        self._port = parsed.port or 80
        self._local = threading.local()

    def _get_conn(self) -> http.client.HTTPConnection:
        conn: http.client.HTTPConnection | None = getattr(self._local, "conn", None)
        if conn is None:
            conn = http.client.HTTPConnection(self._host, self._port, timeout=self.timeout)
            self._local.conn = conn
        return conn

    def _reset_conn(self) -> None:
        conn: http.client.HTTPConnection | None = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._local.conn = None

    def call(self, action: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        path = f"/gw/{action.lstrip('/')}"
        body = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
        headers = {"Content-Type": "application/json; charset=utf-8", "Connection": "keep-alive"}
        for attempt in range(2):
            conn = self._get_conn()
            try:
                conn.request("POST", path, body=body, headers=headers)
                resp = conn.getresponse()
                raw = resp.read().decode("utf-8", errors="replace")
                if resp.will_close:
                    self._reset_conn()
                try:
                    data = json.loads(raw) if raw else {}
                except Exception:
                    data = {"error": raw}
                if resp.status >= 400:
                    msg = str(data.get("error") or f"HTTP {resp.status}")
                    kind = str(data.get("kind") or ("transient" if resp.status >= 500 else "structural"))
                    raise GatewayError(resp.status, msg, kind=kind, payload=data)
                if not data.get("ok", True):
                    raise GatewayError(
                        resp.status,
                        str(data.get("error") or "gateway returned ok=false"),
                        kind=str(data.get("kind") or "business"),
                        payload=data,
                    )
                return data
            except GatewayError:
                raise
            except (http.client.NotConnected, http.client.RemoteDisconnected, http.client.BadStatusLine, ConnectionResetError, BrokenPipeError) as e:
                self._reset_conn()
                if attempt == 0:
                    continue
                raise GatewayError(599, f"ConnectError/Timeout: {e}", kind="transient") from e
            except (TimeoutError, OSError, http.client.HTTPException) as e:
                self._reset_conn()
                raise GatewayError(599, f"ConnectError/Timeout: {e}", kind="transient") from e
        raise GatewayError(599, "ConnectError", kind="transient")

    # --- 便捷方法（返回数据结构见 CONTRACT.md §5） ---
    def cloudx_export_catalog(self) -> dict[str, Any]:
        """返回 {"ok": True, "items": [{"barcode", "sku_id", "name"}]}。"""
        return self.call("cloudx_export_catalog", {})

    def riverb_export_tagged(self) -> dict[str, Any]:
        """返回 {"ok": True, "items": [{"barcode", "sku_id", "name", "is_combo_parent": bool}]}。"""
        return self.call("riverb_export_tagged", {})

    def swiftc_export_tagged(self) -> dict[str, Any]:
        """返回 {"ok": True, "items": [{"barcode", "sku_id", "spu_id", "name"}]}。"""
        return self.call("swiftc_export_tagged", {})

    def riverb_export_combo_relations(self) -> dict[str, Any]:
        """返回 {"ok": True, "relations": [{"parent_barcode", "parent_sku", "child_barcode", "child_sku", "ratio": int}]}。"""
        return self.call("riverb_export_combo_relations", {})

    def cloudx_poll_flows(self, store_codes: list[str], start_ts: str, end_ts: str, page: int = 1, page_size: int = 50) -> dict[str, Any]:
        """返回 {"ok": True, "flows": [{"flow_id", "store_code", "sku_id", "barcode", "operate_type", "moving_cnt", "remark", "operator", "created_at"}], "has_more": bool}。"""
        return self.call(
            "cloudx_poll_flows",
            {"store_codes": store_codes, "start_ts": start_ts, "end_ts": end_ts, "page": page, "page_size": page_size},
        )

    def riverb_poll_flows(self, warehouse_code: str, start_ts: str, end_ts: str, page: int = 1, page_size: int = 50) -> dict[str, Any]:
        """返回 {"ok": True, "flows": [{"flow_id", "warehouse_code", "sku_id", "barcode", "biz_type", "change_qty", "operator", "reason", "created_at"}], "has_more": bool}。"""
        return self.call(
            "riverb_poll_flows",
            {"warehouse_code": warehouse_code, "start_ts": start_ts, "end_ts": end_ts, "page": page, "page_size": page_size},
        )

    def swiftc_poll_flows(self, store_codes: list[str], start_date: str, end_date: str, page: int = 1, page_size: int = 50) -> dict[str, Any]:
        """返回 {"ok": True, "flows": [{"flow_id", "store_code", "sku_id", "barcode", "flow_type": int, "change_num": int, "pre_stock", "stock", "operator", "operator_uid": int, "created_at"}], "has_more": bool}。"""
        return self.call(
            "swiftc_poll_flows",
            {"store_codes": store_codes, "start_date": start_date, "end_date": end_date, "page": page, "page_size": page_size},
        )

    def cloudx_read_stock(self, store_code: str) -> dict[str, Any]:
        """返回 {"ok": True, "items": [{"sku_id", "barcode", "qty"}]}。"""
        return self.call("cloudx_read_stock", {"store_code": store_code})

    def riverb_read_stock(self, warehouse_code: str, sku_ids: list[str]) -> dict[str, Any]:
        """写前实时重读（须传 sku_ids 列表），返回 {"ok": True, "items": [{"sku_id", "barcode", "qty", "is_batch_managed", "shelf_life_days"}]}。"""
        return self.call("riverb_read_stock", {"warehouse_code": warehouse_code, "sku_ids": sku_ids})

    def riverb_export_warehouse_stock(self, warehouse_code: str) -> dict[str, Any]:
        """校准初始全仓快照，返回 {"ok": True, "items": [{"sku_id", "barcode", "qty", "is_batch_managed", "shelf_life_days"}]}。"""
        return self.call("riverb_export_warehouse_stock", {"warehouse_code": warehouse_code})

    def swiftc_bulk_read(self, store_code: str, sku_codes: list[str] | str, page_size: int = 50) -> dict[str, Any]:
        """返回 {"ok": True, "items": [{"sku_id", "spu_id", "barcode", "qty"}]}。"""
        return self.call("swiftc_bulk_read", {"store_code": store_code, "sku_codes": sku_codes, "page_size": page_size})

    def cloudx_delta_write(self, rows: list[dict[str, Any]], reason: str) -> dict[str, Any]:
        """入参行 {"store_code", "sku_id", "barcode", "delta"}；返回 {"ok": True, "row_results": [{"store_code", "sku_id", "barcode", "ok": bool, "error"?}]}。"""
        return self.call("cloudx_delta_write", {"rows": rows, "reason": reason})

    def riverb_abs_write(self, rows: list[dict[str, Any]], reason: str, operator: str = "omnisync_bot") -> dict[str, Any]:
        """入参行 {"warehouse_code", "sku_id", "barcode", "target_qty"}；返回 {"ok": True, "row_results": [{"warehouse_code", "sku_id", "barcode", "ok": bool, "error"?}]}。"""
        return self.call("riverb_abs_write", {"rows": rows, "reason": reason, "operator": operator})

    def swiftc_abs_write(self, rows: list[dict[str, Any]], operator: str = "omnisync_bot", operator_uid: int = 90001) -> dict[str, Any]:
        """入参行 {"store_code", "sku_id", "spu_id", "barcode", "target_qty"}；返回 {"ok": True, "row_results": [{"store_code", "sku_id", "barcode", "ok": bool, "error"?}]}。"""
        return self.call("swiftc_abs_write", {"rows": rows, "operator": operator, "operator_uid": operator_uid})
