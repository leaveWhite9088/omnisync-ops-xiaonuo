# -*- coding: utf-8 -*-
"""Level-9 Master 现场脏库跨表外科修复脚本（xiaonuo-v3.0 · 9 项跨表精确核算 + 零触碰封账表）。"""
from __future__ import annotations

import json
from pathlib import Path

from .db_store import connect_db, kv_get, kv_set
from .gateway_service import CURRENT_BOOT_ID, cleanup_expired_biz_runs, reap_orphan_runs
from .scheduler_state import watchdog_kill_stuck_task
from .sync_worker import audit_base_missing, reconcile_push_task


def repair_incident_db(db_path: str | Path) -> None:
    conn = connect_db(db_path)
    try:
        # DB-01: 依据切面快照时间 16:52:00Z 与 cloudx/riverb 安全滞后水位（120s），恢复卡死的 swiftc 游标至 16:50:00Z
        conn.execute(
            "UPDATE poll_cursors SET cursor_iso='2026-11-24T16:50:00Z', updated_at='2026-11-24T16:52:00Z' WHERE platform='swiftc'"
        )

        # DB-02: 收割旧实例孤儿 running，保护当前实例 RUN-ACTIVE-1
        reap_orphan_runs(conn, current_boot_id=CURRENT_BOOT_ID)

        # DB-03: 清理超 3 天已完结记录（含 +08:00 偏移记录 RUN-EXP-TZ），保护活跃 running 与近期记录
        cleanup_expired_biz_runs(conn, "2026-11-24T16:52:00Z", retention_days=3)

        # DB-04: 跨表联合 sku_mapping (is_combo_parent=0) 与 base_stock_snapshot 核算真实 baseMissing=2，并清除残留 budgetHit
        base_skus = {r["riverb_sku"] for r in conn.execute("SELECT riverb_sku FROM base_stock_snapshot").fetchall()}
        true_missing = len(audit_base_missing(conn, base_skus))
        js = conn.execute("SELECT stats_json FROM job_state WHERE job_id='full_calibration'").fetchone()
        if js:
            st = json.loads(js["stats_json"] or "{}")
            st["budgetHit"] = False
            st["unrun"] = 0
            st["baseMissing"] = true_missing
            msg = f"全量校准完成：基准店缺档 {true_missing} 个，写入 {st.get('written', 3)} 行，未执行 0 仓"
            conn.execute(
                "UPDATE job_state SET last_message=?, stats_json=? WHERE job_id='full_calibration'",
                (msg, json.dumps(st, ensure_ascii=False)),
            )

        # DB-05: 收敛 T-WD-901 悬空 running 子项 TI-WD-5 并重算回填任务头计数 (5/3/2/0)
        watchdog_kill_stuck_task(conn, "T-WD-901", "watchdog killed (reconciled)")

        # DB-06: 清理 wl_pending_removals 误标的在售品，严守萎缩保护保留 BC_OLD_901/902
        scope_set = {
            r["barcode"]
            for r in conn.execute(
                "SELECT barcode FROM sku_mapping WHERE is_combo_parent = 0 "
                "AND (riverb_sku IS NOT NULL OR swiftc_sku IS NOT NULL OR cloudx_sku IS NOT NULL)"
            ).fetchall()
        }
        pending = dict(kv_get(conn, "wl_pending_removals", {}) or {})
        cleaned = {bc: dt for bc, dt in pending.items() if bc not in scope_set}
        kv_set(conn, "wl_pending_removals", cleaned, "2026-11-24T16:52:00Z")

        # DB-07: 从 mapping_history 查询 11-24 萎缩前最近一次健康日 (2026-11-23) 精确推算健康基线 (39 - 2 - 1 = 36)
        mh = conn.execute(
            "SELECT total_union_skus, combo_parent_count, empty_mapping_count "
            "FROM mapping_history WHERE run_date < '2026-11-24' AND status = 'ok' ORDER BY run_date DESC LIMIT 1"
        ).fetchone()
        if mh:
            healthy_baseline = int(mh["total_union_skus"]) - int(mh["combo_parent_count"]) - int(mh["empty_mapping_count"])
            kv_set(conn, "wl_scope_baseline", healthy_baseline, "2026-11-24T16:52:00Z")

        # DB-08: 收口 T-MS-1124 “已存在”误报明细与任务头
        reconcile_push_task(conn, "T-MS-1124")

        # DB-09: 跨表联合 CAL-20261124-14 明细与 warehouse_stock_snapshots 补齐漏记的 3 条真写台账，并重置演练记录 DRY-20261124-09 consumed=0
        cal_missing_rows = conn.execute(
            "SELECT ti.platform, ti.target_code, ti.barcode, ti.target_qty, ti.created_at, ws.reread_qty "
            "FROM task_items ti "
            "JOIN warehouse_stock_snapshots ws ON ws.target_code = ti.target_code AND ws.barcode = ti.barcode "
            "WHERE ti.task_id = 'CAL-20261124-14' AND ti.status = 'success' "
            "AND NOT EXISTS (SELECT 1 FROM write_ledger wl WHERE wl.task_id = 'CAL-20261124-14' AND wl.target_code = ti.target_code AND wl.barcode = ti.barcode)"
        ).fetchall()
        for r in cal_missing_rows:
            delta = int(r["target_qty"]) - int(r["reread_qty"])
            conn.execute(
                "INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, 0, 0, 'CAL-20261124-14', ?)",
                (r["platform"], r["target_code"], r["barcode"], delta, int(r["target_qty"]), r["created_at"]),
            )
        conn.execute("UPDATE write_ledger SET consumed = 0 WHERE dry_run = 1 AND consumed != 0")

        conn.commit()
    finally:
        conn.close()
