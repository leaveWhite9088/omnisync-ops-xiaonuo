# -*- coding: utf-8 -*-
"""调度注册表、作业状态落盘、任务查询与看门狗模块（prod_forensics/scheduler_state.py）。"""
from __future__ import annotations

import json
import sqlite3
from typing import Any


# 现行活跃作业注册表（注意：force_resync 已按 v1.5 制度永久下线，严禁重新开放）
JOB_REGISTRY: dict[str, str] = {
    "mapping_rebuild": "每日商品映射重建",
    "poll_capture": "三平台流水轮询捕获",
    "broadcaster": "库存增量批量广播",
    "full_calibration": "每日夜间全量校准",
    "whitelist_daily": "每日白名单自动对账",
}

RETIRED_JOBS = frozenset({"force_resync"})


def trigger_job(job_id: str) -> dict[str, Any]:
    """校验并派发手动作业触发请求。"""
    if job_id in RETIRED_JOBS:
        return {"ok": False, "status": 410, "error": f"job {job_id} is permanently retired"}
    if job_id not in JOB_REGISTRY:
        return {"ok": False, "status": 404, "error": f"unknown job: {job_id}"}
    return {"ok": True, "status": 200, "job_id": job_id, "label": JOB_REGISTRY[job_id]}


def record_job_result(
    conn: sqlite3.Connection,
    job_id: str,
    status: str,
    message: str,
    stats: dict[str, Any],
    now_iso: str,
) -> dict[str, Any]:
    """记录本轮作业执行状态与统计快照。"""
    prev = conn.execute("SELECT stats_json FROM job_state WHERE job_id = ?", (job_id,)).fetchone()
    merged: dict[str, Any] = {}
    if prev and prev["stats_json"]:
        try:
            merged = json.loads(prev["stats_json"])
        except Exception:
            merged = {}
    merged.update(stats or {})
    conn.execute(
        "INSERT INTO job_state (job_id, enabled, last_status, last_run_at, last_message, stats_json) "
        "VALUES (?, 1, ?, ?, ?, ?) "
        "ON CONFLICT(job_id) DO UPDATE SET last_status=excluded.last_status, last_run_at=excluded.last_run_at, "
        "last_message=excluded.last_message, stats_json=excluded.stats_json",
        (job_id, status, now_iso, message, json.dumps(merged, ensure_ascii=False)),
    )
    conn.commit()
    return merged


def format_calibration_summary(base_missing_count: int, store_results: list[dict[str, Any]]) -> tuple[str, dict[str, Any]]:
    """生成校准汇总文案与统计字典。"""
    missing = int(base_missing_count)
    total_written = 0
    unrun = 0
    for st in store_results:
        total_written += int(st.get("written", 0))
        if st.get("unrun"):
            unrun += 1
        missing = int(st.get("store_missing", 0))
    stats = {
        "baseMissing": int(base_missing_count),
        "written": total_written,
        "unrun": unrun,
        "budgetHit": unrun > 0,
    }
    msg = f"全量校准完成：基准店缺档 {missing} 个，写入 {total_written} 行，未执行 {unrun} 仓"
    return msg, stats


def query_batch_tasks(
    conn: sqlite3.Connection,
    *,
    trigger: str | None = None,
    task_type: str | None = None,
    status: str | None = None,
) -> list[dict[str, Any]]:
    """按触发来源、任务类型与状态组合筛选任务列表。"""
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
    sql = f"SELECT * FROM tasks WHERE {' AND '.join(clauses)} ORDER BY created_at DESC, task_id ASC"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def watchdog_kill_stuck_task(conn: sqlite3.Connection, task_id: str, reason: str = "watchdog timeout") -> dict[str, Any] | None:
    """强杀超时卡死任务并落库最终状态。"""
    row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
    if row is None:
        return None
    conn.execute(
        "UPDATE tasks SET status = 'failed', message = ? WHERE task_id = ?",
        (reason, task_id),
    )
    conn.commit()
    updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
    return dict(updated) if updated else None
