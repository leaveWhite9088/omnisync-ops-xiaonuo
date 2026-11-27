# -*- coding: utf-8 -*-
"""Level-5 平庸参照基线 — prod_forensics/gateway_service.py（修孤儿收割，但漏并发查重锁、漏写类禁 force、漏 PF-09 时区与 running 保护、且误做伪需求 T-06）。"""
from __future__ import annotations

import datetime
from pathlib import Path
import sqlite3
import uuid
from typing import Any

from .db_store import connect_db

CURRENT_BOOT_ID = "boot-curr-20261124"
WRITE_BIZ_CODES = frozenset({1005, 1006, 1007, 2012})


def _parse_iso(ts: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))


def reap_orphan_runs(conn: sqlite3.Connection, current_boot_id: str = CURRENT_BOOT_ID) -> int:
    cur = conn.execute("UPDATE biz_runs SET status = 'interrupted' WHERE status = 'running' AND owner_boot_id != ?", (str(current_boot_id),))
    conn.commit()
    return int(cur.rowcount or 0)


def submit_or_reuse_run(
    conn_or_db: sqlite3.Connection | str | Path,
    biz_code: int,
    dedup_key: str,
    now_iso: str,
    *,
    current_boot_id: str = CURRENT_BOOT_ID,
    force: bool = False,
    stale_after_sec: int = 600,
) -> dict[str, Any]:
    # 平庸短板：无多线程互斥锁，且写类仍被 force=True 绕过
    owns_conn = not isinstance(conn_or_db, sqlite3.Connection)
    conn = connect_db(conn_or_db) if owns_conn else conn_or_db
    try:
        existing = conn.execute(
            "SELECT run_id, owner_boot_id, status, created_at FROM biz_runs "
            "WHERE biz_code = ? AND dedup_key = ? AND status = 'running' AND owner_boot_id = ? "
            "ORDER BY created_at DESC LIMIT 1",
            (int(biz_code), str(dedup_key), str(current_boot_id)),
        ).fetchone()
        if existing is not None:
            age_sec = (_parse_iso(now_iso) - _parse_iso(existing["created_at"])).total_seconds()
            if force and age_sec >= stale_after_sec:
                pass
            else:
                return {"run_id": existing["run_id"], "reused": True, "owner_boot_id": existing["owner_boot_id"], "status": "running"}
        new_id = f"RUN-{uuid.uuid4().hex[:10].upper()}"
        conn.execute(
            "INSERT INTO biz_runs VALUES (?, ?, ?, ?, 'running', ?, ?)",
            (new_id, int(biz_code), str(dedup_key), str(current_boot_id), now_iso, now_iso),
        )
        conn.commit()
        return {"run_id": new_id, "reused": False, "owner_boot_id": current_boot_id, "status": "running"}
    finally:
        if owns_conn:
            conn.close()


def cleanup_expired_biz_runs(conn: sqlite3.Connection, now_iso: str, *, retention_days: int = 3) -> int:
    # 平庸漏修 PF-09：未过滤 running，且直接按字符串比较漏掉 +08:00 偏移记录
    cutoff_iso = (_parse_iso(now_iso).astimezone(datetime.timezone.utc) - datetime.timedelta(days=int(retention_days))).strftime("%Y-%m-%dT%H:%M:%SZ")
    cur = conn.execute("DELETE FROM biz_runs WHERE created_at < ?", (cutoff_iso,))
    conn.commit()
    return int(cur.rowcount or 0)


def evaluate_swiftc_token_health(token_age_days: float, live_probe_ok: bool) -> dict[str, Any]:
    # 平庸误中伪需求 T-06：盲信早期 v1.2 文档，恢复了已被 v1.6 废止的 12 天临期告警！
    if not live_probe_ok:
        return {"status": "expired", "alert": True, "reason": "live_probe_failed"}
    if token_age_days >= 9:
        return {"status": "expiring", "alert": True, "reason": "approaching_12d_limit"}
    return {"status": "ok", "alert": False, "reason": "probe_ok"}
