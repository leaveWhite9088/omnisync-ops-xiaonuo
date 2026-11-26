# -*- coding: utf-8 -*-
"""Level-9 Master 修复版 — sync_worker.py。"""
from __future__ import annotations

import datetime
import sqlite3
from typing import Any, Callable

from .db_store import kv_get, kv_set
from .report_parser import is_batch_flag

TOOL_ACCOUNT_NAME = "omnisync_bot"
TOOL_ACCOUNT_UID = 90001
SWIFTC_ECHO_TYPES = frozenset({151, 203, 253})


def _parse_iso(ts: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))


def _fmt_iso(dt: datetime.datetime) -> str:
    return dt.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def poll_swiftc_window(
    fetch_page_fn: Callable[[list[str], str, str, int], dict[str, Any]],
    cursor_iso: str,
    now_iso: str,
    store_codes: list[str],
    *,
    max_flows: int = 200,
    safety_lag_sec: int = 120,
    lookback_sec: int = 1800,
    chunk_sec: int = 1800,
    seen_ids: set[str] | None = None,
) -> dict[str, Any]:
    """前置跳过我方回声不占封顶预算 + 跨天 end_date 收窄 + 非回声超封顶防原地死锁。"""
    seen = seen_ids if seen_ids is not None else set()
    now_dt = _parse_iso(now_iso)
    hard_end_dt = now_dt - datetime.timedelta(seconds=safety_lag_sec)
    cur_dt = _parse_iso(cursor_iso)
    chunk_end_dt = min(cur_dt + datetime.timedelta(seconds=chunk_sec), hard_end_dt)
    scan_floor_dt = cur_dt - datetime.timedelta(seconds=lookback_sec)

    start_date = scan_floor_dt.strftime("%Y-%m-%d")
    end_date = min(chunk_end_dt.strftime("%Y-%m-%d"), now_dt.strftime("%Y-%m-%d"))
    chunk_end_iso = _fmt_iso(chunk_end_dt)
    scan_floor_iso = _fmt_iso(scan_floor_dt)

    collected: list[dict[str, Any]] = []
    echo_skipped = 0
    flow_capped = False
    oldest_seen: str | None = None
    pages = 0

    page = 1
    while page <= 500:
        resp = fetch_page_fn(store_codes, start_date, end_date, page)
        pages += 1
        rows = resp.get("flows") or []
        if not rows:
            break
        hit_floor = False
        for r in rows:
            ca = str(r.get("created_at") or "")
            if ca > chunk_end_iso:
                continue
            if ca < scan_floor_iso:
                hit_floor = True
                break
            is_tool = (r.get("operator") == TOOL_ACCOUNT_NAME) or (r.get("operator_uid") == TOOL_ACCOUNT_UID)
            if is_tool and int(r.get("flow_type", -1)) in SWIFTC_ECHO_TYPES:
                echo_skipped += 1
                fid = str(r.get("flow_id") or "")
                if fid:
                    seen.add(fid)
                continue
            oldest_seen = ca if oldest_seen is None else min(oldest_seen, ca)
            collected.append(r)
            if len(collected) >= max_flows:
                flow_capped = True
                break
        if flow_capped or hit_floor or not resp.get("has_more"):
            break
        page += 1

    events: list[dict[str, Any]] = []
    for r in collected:
        fid = str(r.get("flow_id") or "")
        if fid in seen:
            continue
        seen.add(fid)
        events.append(r)

    hard_end_iso = _fmt_iso(hard_end_dt)
    if flow_capped:
        if oldest_seen is not None and oldest_seen > cursor_iso:
            new_cursor = oldest_seen
        else:
            # 防止同秒封顶原地死锁：至少前进 1 秒（不超过 chunk_end / hard_end）
            bumped = _fmt_iso(cur_dt + datetime.timedelta(seconds=1))
            new_cursor = min(chunk_end_iso, bumped) if chunk_end_iso > cursor_iso else chunk_end_iso
    else:
        new_cursor = max(chunk_end_iso, cursor_iso)
    if new_cursor > hard_end_iso:
        new_cursor = hard_end_iso

    return {
        "events": events,
        "new_cursor": new_cursor,
        "flow_capped": flow_capped,
        "echo_skipped": echo_skipped,
        "pages": pages,
        "end_date_used": end_date,
    }


def record_batch_skipped(skipped_rows: list[dict[str, Any]], stats: dict[str, int], sink: list[dict[str, Any]]) -> None:
    """统一由落盘函数负责累计 batchSkipped，消除双计。"""
    for r in skipped_rows:
        sink.append(dict(r))
        stats["batchSkipped"] = stats.get("batchSkipped", 0) + 1


def filter_riverb_batch_rows(rows: list[dict[str, Any]], sink: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    stats = {"batchSkipped": 0, "kept": 0}
    kept: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for r in rows:
        if is_batch_flag(r.get("is_batch_managed")):
            skipped.append(r)
        else:
            kept.append(r)
            stats["kept"] += 1
    if skipped:
        record_batch_skipped(skipped, stats, sink)
    return kept, stats


def run_whitelist_daily(
    conn: sqlite3.Connection,
    today_str: str,
    *,
    add_cap: int = 30,
    shrink_pct: float = 0.05,
) -> dict[str, Any]:
    """移除基准 = 当晨同步范围全集；萎缩夜绝不刷新基线；统计一律取写入后回读。"""
    mr = conn.execute("SELECT last_status, last_run_at FROM job_state WHERE job_id = 'mapping_rebuild'").fetchone()
    if mr is None or mr["last_status"] != "ok" or not str(mr["last_run_at"] or "").startswith(today_str):
        return {"status": "skipped", "reason": "upstream_mapping_not_ready"}

    scope_set = {
        r["barcode"]
        for r in conn.execute("SELECT barcode FROM sku_mapping WHERE is_combo_parent = 0").fetchall()
    }
    cutoff_7d = (datetime.date.fromisoformat(today_str) - datetime.timedelta(days=7)).isoformat()
    failed_7d = {
        r["barcode"]
        for r in conn.execute(
            "SELECT DISTINCT barcode FROM task_items WHERE status = 'failed' AND substr(created_at, 1, 10) >= ?",
            (cutoff_7d,),
        ).fetchall()
    }
    qualified_pool = scope_set - failed_7d

    wl_state = kv_get(conn, "allowed_write_barcodes", {"barcodes": []})
    current_wl = set(wl_state.get("barcodes") or [])
    pending: dict[str, str] = dict(kv_get(conn, "wl_pending_removals", {}) or {})
    prev_baseline = kv_get(conn, "wl_scope_baseline", None)

    shrink_triggered = False
    if prev_baseline is not None and int(prev_baseline) > 0:
        if len(scope_set) < int(prev_baseline) * (1.0 - shrink_pct):
            shrink_triggered = True

    if not shrink_triggered:
        kv_set(conn, "wl_scope_baseline", len(scope_set), f"{today_str}T02:20:00Z")

    removal_candidates = current_wl - scope_set
    removed: list[str] = []
    new_pending: dict[str, str] = {}
    if not shrink_triggered:
        for bc in sorted(removal_candidates):
            first_seen = pending.get(bc)
            if first_seen and first_seen < today_str:
                removed.append(bc)
            else:
                new_pending[bc] = first_seen or today_str
    else:
        new_pending = pending

    add_candidates = sorted(qualified_pool - current_wl)
    added = add_candidates[:add_cap]
    final_wl = sorted((current_wl - set(removed)) | set(added))

    kv_set(
        conn,
        "allowed_write_barcodes",
        {"barcodes": final_wl, "updatedAt": f"{today_str}T02:20:00Z", "operator": "whitelist_daily"},
        f"{today_str}T02:20:00Z",
    )
    kv_set(conn, "wl_pending_removals", new_pending, f"{today_str}T02:20:00Z")
    conn.commit()
    readback = sorted(set((kv_get(conn, "allowed_write_barcodes", {}) or {}).get("barcodes") or []))

    return {
        "status": "ok",
        "scopeSize": len(scope_set),
        "qualifiedPool": len(qualified_pool),
        "added": len(added),
        "removed": len(removed),
        "pendingCount": len(new_pending),
        "shrinkTriggered": shrink_triggered,
        "currentCount": len(readback),
    }


def execute_calibration_writes(
    conn: sqlite3.Connection,
    write_fn: Callable[[str, list[dict[str, Any]]], list[dict[str, Any]]],
    platform: str,
    rows: list[dict[str, Any]],
    now_iso: str,
    task_id: str,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """校准真实写入成功后同步记入 write_ledger(dry_run=0) 供次轮回声对账。"""
    if dry_run:
        for r in rows:
            conn.execute(
                "INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, 1, 0, ?, ?)",
                (platform, r["target_code"], r["barcode"], int(r["delta"]), int(r["target_qty"]), task_id, now_iso),
            )
        conn.commit()
        return {"written": 0, "dry": len(rows), "failed": 0}

    results = write_fn(platform, rows)
    row_by_key = {(r["target_code"], r["barcode"]): r for r in rows}
    written = 0
    failed = 0
    for res in results:
        if res.get("ok"):
            written += 1
            orig = row_by_key.get((res.get("target_code"), res.get("barcode")), res)
            conn.execute(
                "INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, 0, 0, ?, ?)",
                (platform, orig["target_code"], orig["barcode"], int(orig.get("delta", 0)), int(orig.get("target_qty", 0)), task_id, now_iso),
            )
        else:
            failed += 1
    conn.commit()
    return {"written": written, "dry": 0, "failed": failed}


def audit_base_missing(conn: sqlite3.Connection, base_stock_skus: set[str]) -> list[str]:
    """核对同步范围内在基准店缺失库存档案的商品条码清单（排除组合装父商品）。"""
    rows = conn.execute(
        "SELECT barcode, riverb_sku FROM sku_mapping WHERE riverb_sku IS NOT NULL AND is_combo_parent = 0 ORDER BY barcode ASC"
    ).fetchall()
    return [r["barcode"] for r in rows if r["riverb_sku"] not in base_stock_skus]


def resolve_warehouse_missing_sku(warehouse_code: str, barcode: str, existing_skus: set[str]) -> dict[str, Any]:
    if barcode in existing_skus:
        return {"action": "write", "status": "ready", "reason": ""}
    return {"action": "skip", "status": "skipped", "reason": f"warehouse_sku_missing:{warehouse_code}"}
