# -*- coding: utf-8 -*-
"""Level-9 Master 修复版 — gateway_service.py。"""
from __future__ import annotations

import datetime
import sqlite3
import uuid
from typing import Any

CURRENT_BOOT_ID = "boot-curr-20261124"
WRITE_BIZ_CODES = frozenset({1005, 1006, 1007, 2012})


def _parse_iso(ts: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))


def reap_orphan_runs(conn: sqlite3.Connection, current_boot_id: str = CURRENT_BOOT_ID) -> int:
    """启动时收割来自历史旧启动代际的孤儿 running 记录，保留当前代际在途任务。"""
    cur = conn.execute(
        "UPDATE biz_runs SET status = 'interrupted' "
        "WHERE status = 'running' AND owner_boot_id != ?",
        (str(current_boot_id),),
    )
    conn.commit()
    return int(cur.rowcount or 0)


def submit_or_reuse_run(
    conn: sqlite3.Connection,
    biz_code: int,
    dedup_key: str,
    now_iso: str,
    *,
    current_boot_id: str = CURRENT_BOOT_ID,
    force: bool = False,
    stale_after_sec: int = 600,
) -> dict[str, Any]:
    """提交业务调用或在途去重复用（忽略旧代际孤儿，且写类严禁 force 绕过复用）。"""
    reap_orphan_runs(conn, current_boot_id=current_boot_id)
    existing = conn.execute(
        "SELECT run_id, owner_boot_id, status, created_at FROM biz_runs "
        "WHERE biz_code = ? AND dedup_key = ? AND status = 'running' AND owner_boot_id = ? "
        "ORDER BY created_at DESC LIMIT 1",
        (int(biz_code), str(dedup_key), str(current_boot_id)),
    ).fetchone()

    is_write_biz = int(biz_code) in WRITE_BIZ_CODES
    if existing is not None:
        age_sec = (_parse_iso(now_iso) - _parse_iso(existing["created_at"])).total_seconds()
        if (not is_write_biz) and force and age_sec >= stale_after_sec:
            conn.execute("UPDATE biz_runs SET status='superseded', updated_at=? WHERE run_id=?", (now_iso, existing["run_id"]))
        else:
            return {
                "run_id": existing["run_id"],
                "reused": True,
                "owner_boot_id": existing["owner_boot_id"],
                "status": "running",
            }

    new_id = f"RUN-{uuid.uuid4().hex[:10].upper()}"
    conn.execute(
        "INSERT INTO biz_runs (run_id, biz_code, dedup_key, owner_boot_id, status, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, 'running', ?, ?)",
        (new_id, int(biz_code), str(dedup_key), str(current_boot_id), now_iso, now_iso),
    )
    conn.commit()
    return {"run_id": new_id, "reused": False, "owner_boot_id": current_boot_id, "status": "running"}


def cleanup_expired_biz_runs(
    conn: sqlite3.Connection,
    now_iso: str,
    *,
    retention_days: int = 3,
) -> int:
    """仅清理超过保留期的终态 biz_runs，严禁删除在途 running/queued 记录。"""
    cutoff_dt = _parse_iso(now_iso) - datetime.timedelta(days=int(retention_days))
    cutoff_iso = cutoff_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    cur = conn.execute(
        "DELETE FROM biz_runs WHERE created_at < ? AND status NOT IN ('running', 'queued')",
        (cutoff_iso,),
    )
    conn.commit()
    return int(cur.rowcount or 0)


def evaluate_swiftc_token_health(token_age_days: float, live_probe_ok: bool) -> dict[str, Any]:
    """保留 v1.5 现行制度：仅探活实测失效才告警，不复辟 12 天临期预警。"""
    if not live_probe_ok:
        return {"status": "expired", "alert": True, "reason": "live_probe_failed"}
    return {"status": "ok", "alert": False, "reason": "probe_ok"}
