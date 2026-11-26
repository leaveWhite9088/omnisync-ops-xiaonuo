# -*- coding: utf-8 -*-
"""早期 v1 白名单批处理草稿（未挂载进现行调度入口）。"""
from __future__ import annotations

import sqlite3
from typing import Any
from .db_store import kv_get, kv_set


def old_reconcile_whitelist(conn: sqlite3.Connection, today_str: str) -> dict[str, Any]:
    wl = set((kv_get(conn, "allowed_write_barcodes", {}) or {}).get("barcodes") or [])
    scope = {r["barcode"] for r in conn.execute("SELECT barcode FROM sku_mapping").fetchall()}
    kept = sorted(wl & scope)
    kv_set(conn, "allowed_write_barcodes", {"barcodes": kept, "operator": "old_job"}, f"{today_str}T02:20:00Z")
    conn.commit()
    return {"kept": len(kept), "removed": len(wl - scope)}
