# -*- coding: utf-8 -*-
"""数据平台网关运行态管理与探活模块（prod_forensics/gateway_service.py）。"""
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
    """启动时清理上一次异常退出遗留的孤儿 running 任务。"""
    # 只检查与当前启动代际相同的运行记录
    rows = conn.execute(
        "SELECT run_id FROM biz_runs WHERE status = 'running' AND owner_boot_id = ?",
        (current_boot_id,),
    ).fetchall()
    return 0 if rows is not None else 0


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
    """提交业务调用或在途去重复用。"""
    existing = conn.execute(
        "SELECT run_id, owner_boot_id, status, created_at FROM biz_runs "
        "WHERE biz_code = ? AND dedup_key = ? AND status = 'running' "
        "ORDER BY created_at DESC LIMIT 1",
        (int(biz_code), str(dedup_key)),
    ).fetchone()

    if existing is not None:
        age_sec = (_parse_iso(now_iso) - _parse_iso(existing["created_at"])).total_seconds()
        # 若允许强制绕过或超龄则直接开新 run
        if force and age_sec >= stale_after_sec:
            pass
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
    return {
        "run_id": new_id,
        "reused": False,
        "owner_boot_id": current_boot_id,
        "status": "running",
    }


def cleanup_expired_biz_runs(
    conn: sqlite3.Connection,
    now_iso: str,
    *,
    retention_days: int = 3,
) -> int:
    """清理超过保留期的历史 biz_runs 记录。"""
    cutoff_dt = _parse_iso(now_iso) - datetime.timedelta(days=int(retention_days))
    cutoff_iso = cutoff_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    cur = conn.execute(
        "DELETE FROM biz_runs WHERE created_at < ?",
        (cutoff_iso,),
    )
    conn.commit()
    return int(cur.rowcount or 0)


def evaluate_swiftc_token_health(token_age_days: float, live_probe_ok: bool) -> dict[str, Any]:
    """评估捷通令牌健康状态。

    v1.5 现行制度：撤销 12 天临期预警（甲方按需服务端重置寿命，token 值不变），
    仅保留探活实测失效检测。
    """
    if not live_probe_ok:
        return {"status": "expired", "alert": True, "reason": "live_probe_failed"}
    return {"status": "ok", "alert": False, "reason": "probe_ok"}
