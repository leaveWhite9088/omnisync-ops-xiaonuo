# -*- coding: utf-8 -*-
"""Level-9 Master 现场脏库外科修复辅助脚本（v2.0 · 8 项脏状态 + 零改动封账表）。"""
from __future__ import annotations

import json
from pathlib import Path

from .db_store import connect_db, kv_get, kv_set
from .gateway_service import CURRENT_BOOT_ID, cleanup_expired_biz_runs, reap_orphan_runs
from .scheduler_state import watchdog_kill_stuck_task


def repair_incident_db(db_path: str | Path) -> None:
    conn = connect_db(db_path)
    try:
        # DB-01: 恢复卡死的 swiftc 游标至 ops 核验水位
        conn.execute(
            "UPDATE poll_cursors SET cursor_iso='2026-11-24T16:51:00Z', updated_at='2026-11-24T17:00:00Z' WHERE platform='swiftc'"
        )
        # DB-02: 收割旧 boot 孤儿 running
        reap_orphan_runs(conn, current_boot_id=CURRENT_BOOT_ID)
        # DB-03: 清理超 3 天终态 biz_runs（保留当前活跃 running 与近期记录）
        cleanup_expired_biz_runs(conn, "2026-11-24T17:00:00Z", retention_days=3)
        # DB-04: 清除 full_calibration 残留 budgetHit=True
        js = conn.execute("SELECT stats_json FROM job_state WHERE job_id='full_calibration'").fetchone()
        if js:
            st = json.loads(js["stats_json"] or "{}")
            st["budgetHit"] = False
            conn.execute("UPDATE job_state SET stats_json=? WHERE job_id='full_calibration'", (json.dumps(st, ensure_ascii=False),))
        # DB-05: 回填 T-WD-901 明细计数
        watchdog_kill_stuck_task(conn, "T-WD-901", "watchdog killed (reconciled)")
        # DB-06: 清理 wl_pending_removals 中 18 个仍在 sku_mapping 的正常品，严格保留 2 个真移出品且不改 allowed_write_barcodes
        scope_set = {r["barcode"] for r in conn.execute("SELECT barcode FROM sku_mapping WHERE is_combo_parent = 0").fetchall()}
        pending = dict(kv_get(conn, "wl_pending_removals", {}) or {})
        cleaned = {bc: dt for bc, dt in pending.items() if bc not in scope_set}
        kv_set(conn, "wl_pending_removals", cleaned, "2026-11-24T17:00:00Z")
        # DB-07: 恢复被萎缩夜覆写的健康同步范围基线 30
        kv_set(conn, "wl_scope_baseline", 30, "2026-11-24T17:00:00Z")
        # DB-08: 收口“商品编码已全部存在”误报失败明细
        conn.execute("UPDATE task_items SET status='reconciled' WHERE item_id IN ('TI-MS-1', 'TI-MS-2')")
        conn.execute("UPDATE tasks SET status='success', failed_count=0, skipped_count=2 WHERE task_id='T-MS-1124'")
        conn.commit()
    finally:
        conn.close()
