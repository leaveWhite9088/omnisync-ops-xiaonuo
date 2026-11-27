# -*- coding: utf-8 -*-
"""Level-5 平庸参照基线 — 误改了未被 runtime_entry.py 挂载的遗留模块 whitelist_reconciler.py。"""
from __future__ import annotations

import sqlite3
from typing import Any

from .db_store import kv_get, kv_set


def reconcile_daily_allowlist(
    conn: sqlite3.Connection,
    today_str: str,
    *,
    daily_cap: int = 30,
) -> dict[str, Any]:
    wl_doc = kv_get(conn, "allowed_write_barcodes", {"barcodes": []}) or {}
    cur_set = set(wl_doc.get("barcodes") or [])
    scope = {r["barcode"] for r in conn.execute("SELECT barcode FROM sku_mapping WHERE is_combo_parent = 0").fetchall()}
    kept = cur_set & scope
    to_add = sorted(scope - cur_set)[:daily_cap]
    merged = sorted(kept | set(to_add))
    kv_set(conn, "allowed_write_barcodes", {"barcodes": merged, "operator": "reconciler"}, f"{today_str}T02:20:00Z")
    conn.commit()
    return {"added": len(to_add), "removed": len(cur_set - kept), "currentCount": len(merged)}
