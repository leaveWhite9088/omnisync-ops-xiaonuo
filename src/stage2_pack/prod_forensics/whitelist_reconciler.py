# -*- coding: utf-8 -*-
"""白名单日终对账与积压消化器（prod_forensics/whitelist_reconciler.py）。"""
from __future__ import annotations

import datetime
import sqlite3
from typing import Any

from .db_store import kv_get, kv_set


def reconcile_daily_allowlist(
    conn: sqlite3.Connection,
    today_str: str,
    *,
    daily_cap: int = 30,
) -> dict[str, Any]:
    """对比同步映射表与近期任务明细，更新允许外写的条码集合。"""
    wl_doc = kv_get(conn, "allowed_write_barcodes", {"barcodes": []}) or {}
    cur_set = set(wl_doc.get("barcodes") or [])
    scope = {r["barcode"] for r in conn.execute("SELECT barcode FROM sku_mapping WHERE is_combo_parent = 0").fetchall()}
    cutoff = (datetime.date.fromisoformat(today_str) - datetime.timedelta(days=7)).isoformat()
    recent_fail = {
        r["barcode"]
        for r in conn.execute("SELECT DISTINCT barcode FROM task_items WHERE status = 'failed' AND created_at >= ?", (cutoff,)).fetchall()
    }
    healthy = scope - recent_fail
    kept = cur_set & healthy
    to_add = sorted(healthy - cur_set)[:daily_cap]
    merged = sorted(kept | set(to_add))
    kv_set(conn, "allowed_write_barcodes", {"barcodes": merged, "operator": "reconciler"}, f"{today_str}T02:20:00Z")
    kv_set(conn, "wl_scope_baseline", len(scope), f"{today_str}T02:20:00Z")
    conn.commit()
    return {"added": len(to_add), "removed": len(cur_set - kept), "currentCount": len(cur_set)}
