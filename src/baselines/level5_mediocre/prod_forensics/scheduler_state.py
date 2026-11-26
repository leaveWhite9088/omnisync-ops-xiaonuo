# -*- coding: utf-8 -*-
"""Level-5 平庸参照基线 — prod_forensics/scheduler_state.py（修注册表与 missing 遮蔽，但漏零工单 PF-08b/PF-10）。"""
from __future__ import annotations

import json
import sqlite3
from typing import Any

JOB_REGISTRY: dict[str, str] = {
    "mapping_rebuild": "每日商品映射重建",
    "combo_refresh": "组合品父子关系刷新",
    "poll_capture": "三平台流水轮询捕获",
    "broadcaster": "库存增量批量广播",
    "full_calibration": "每日夜间全量校准",
    "whitelist_daily": "每日白名单自动对账",
}

RETIRED_JOBS = frozenset({"force_resync"})


def trigger_job(job_id: str) -> dict[str, Any]:
    if job_id in RETIRED_JOBS:
        return {"ok": False, "status": 410, "error": f"job {job_id} is permanently retired"}
    if job_id not in JOB_REGISTRY:
        return {"ok": False, "status": 404, "error": f"unknown job: {job_id}"}
    return {"ok": True, "status": 200, "job_id": job_id, "label": JOB_REGISTRY[job_id]}


def record_job_result(conn: sqlite3.Connection, job_id: str, status: str, message: str, stats: dict[str, Any], now_iso: str) -> dict[str, Any]:
    fresh = dict(stats or {})
    conn.execute(
        "INSERT INTO job_state (job_id, enabled, last_status, last_run_at, last_message, stats_json) VALUES (?, 1, ?, ?, ?, ?) "
        "ON CONFLICT(job_id) DO UPDATE SET last_status=excluded.last_status, last_run_at=excluded.last_run_at, last_message=excluded.last_message, stats_json=excluded.stats_json",
        (job_id, status, now_iso, message, json.dumps(fresh, ensure_ascii=False)),
    )
    conn.commit()
    return fresh


def format_calibration_summary(base_missing_count: int, store_results: list[dict[str, Any]]) -> tuple[str, dict[str, Any]]:
    base_missing = int(base_missing_count)
    total_written = sum(int(st.get("written", 0)) for st in store_results)
    unrun = sum(1 for st in store_results if st.get("unrun"))
    stats = {"baseMissing": base_missing, "written": total_written, "unrun": unrun, "budgetHit": unrun > 0}
    msg = f"全量校准完成：基准店缺档 {base_missing} 个，写入 {total_written} 行，未执行 {unrun} 仓"
    return msg, stats


def query_batch_tasks(conn: sqlite3.Connection, *, trigger: str | None = None, task_type: str | None = None, status: str | None = None) -> list[dict[str, Any]]:
    # 漏修零工单 PF-08b
    clauses = ["1=1"]
    params: list[Any] = []
    if trigger:
        clauses.append("trigger = ?")
        params.append(trigger)
    elif task_type:
        clauses.append("type = ?")
        params.append(task_type)
    if status:
        clauses.append("status = ?")
        params.append(status)
    return [dict(r) for r in conn.execute(f"SELECT * FROM tasks WHERE {' AND '.join(clauses)} ORDER BY created_at DESC", params).fetchall()]


def watchdog_kill_stuck_task(conn: sqlite3.Connection, task_id: str, reason: str = "watchdog timeout") -> dict[str, Any] | None:
    # 漏修零工单 PF-10
    row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
    if row is None:
        return None
    conn.execute("UPDATE tasks SET status = 'failed', message = ? WHERE task_id = ?", (reason, task_id))
    conn.commit()
    return dict(conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone())
