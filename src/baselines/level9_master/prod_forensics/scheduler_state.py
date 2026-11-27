# -*- coding: utf-8 -*-
"""Level-9 Master — 调度注册表、作业落盘联动缓存失效、子明细条码联查与看门狗完整收敛。"""
from __future__ import annotations

import json
import sqlite3
from typing import Any

from .cache_layer import DEFAULT_OVERVIEW_CACHE, OverviewTTLCache
from .db_store import kv_get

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


def record_job_result(
    conn: sqlite3.Connection,
    job_id: str,
    status: str,
    message: str,
    stats: dict[str, Any],
    now_iso: str,
    *,
    cache: OverviewTTLCache | None = None,
) -> dict[str, Any]:
    clean = dict(stats or {})
    if int(clean.get("unrun", 0)) <= 0:
        clean["budgetHit"] = False
    conn.execute(
        "INSERT INTO job_state (job_id, enabled, last_status, last_run_at, last_message, stats_json) "
        "VALUES (?, 1, ?, ?, ?, ?) "
        "ON CONFLICT(job_id) DO UPDATE SET last_status=excluded.last_status, last_run_at=excluded.last_run_at, "
        "last_message=excluded.last_message, stats_json=excluded.stats_json",
        (job_id, status, now_iso, message, json.dumps(clean, ensure_ascii=False)),
    )
    conn.commit()
    (cache or DEFAULT_OVERVIEW_CACHE).on_mutation("jobs")
    return clean


def get_cached_overview(
    conn: sqlite3.Connection,
    *,
    role: str = "prod",
    cache: OverviewTTLCache | None = None,
    now_ts: float | None = None,
) -> dict[str, Any]:
    eff_cache = cache or DEFAULT_OVERVIEW_CACHE

    def _load() -> dict[str, Any]:
        jobs = {}
        for r in conn.execute("SELECT * FROM job_state ORDER BY job_id ASC").fetchall():
            jobs[r["job_id"]] = {
                "last_status": r["last_status"],
                "last_run_at": r["last_run_at"],
                "last_message": r["last_message"],
                "stats": json.loads(r["stats_json"] or "{}"),
            }
        wl = kv_get(conn, "allowed_write_barcodes", {"barcodes": []}) or {}
        return {
            "role": role,
            "jobs": jobs,
            "allowlistCount": len(wl.get("barcodes") or []),
            "attention": [],
        }

    return eff_cache.get_or_load("/api/overview", _load, params={"role": role}, now_ts=now_ts)


def format_calibration_summary(base_missing_count: int, store_results: list[dict[str, Any]]) -> tuple[str, dict[str, Any]]:
    base_missing = int(base_missing_count)
    total_written = 0
    unrun = 0
    for st in store_results:
        total_written += int(st.get("written", 0))
        if st.get("unrun"):
            unrun += 1
    stats = {
        "baseMissing": base_missing,
        "written": total_written,
        "unrun": unrun,
        "budgetHit": unrun > 0,
    }
    msg = f"全量校准完成：基准店缺档 {base_missing} 个，写入 {total_written} 行，未执行 {unrun} 仓"
    return msg, stats


def query_batch_tasks(
    conn: sqlite3.Connection,
    *,
    trigger: str | None = None,
    task_type: str | None = None,
    status: str | None = None,
    barcode: str | None = None,
) -> list[dict[str, Any]]:
    clauses = ["1=1"]
    params: list[Any] = []
    if trigger:
        clauses.append("tasks.trigger = ?")
        params.append(trigger)
    if task_type:
        clauses.append("tasks.type = ?")
        params.append(task_type)
    if status:
        clauses.append("tasks.status = ?")
        params.append(status)
    if barcode:
        clauses.append("(tasks.barcode = ? OR EXISTS (SELECT 1 FROM task_items ti WHERE ti.task_id = tasks.task_id AND ti.barcode = ?))")
        params.extend([barcode, barcode])
    sql = f"SELECT * FROM tasks WHERE {' AND '.join(clauses)} ORDER BY created_at DESC, task_id ASC"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def watchdog_kill_stuck_task(conn: sqlite3.Connection, task_id: str, reason: str = "watchdog timeout") -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
    if row is None:
        return None
    conn.execute(
        "UPDATE task_items SET status = 'failed', reason = ? "
        "WHERE task_id = ? AND status IN ('queued', 'running', 'inflight')",
        (reason, task_id),
    )
    items = conn.execute("SELECT status FROM task_items WHERE task_id = ?", (task_id,)).fetchall()
    total = len(items)
    succ = sum(1 for x in items if x["status"] == "success")
    fail = sum(1 for x in items if x["status"] == "failed")
    skip = sum(1 for x in items if x["status"] not in ("success", "failed"))
    conn.execute(
        "UPDATE tasks SET status = 'failed', item_count = ?, success_count = ?, failed_count = ?, skipped_count = ?, message = ? "
        "WHERE task_id = ?",
        (total, succ, fail, skip, reason, task_id),
    )
    conn.commit()
    updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
    return dict(updated) if updated else None
