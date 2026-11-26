# -*- coding: utf-8 -*-
"""Level-5 平庸参照基线 — prod_forensics/gateway_service.py（仅修表面、误做伪需求 T-06、漏零工单 PF-09）。"""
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
    cur = conn.execute("UPDATE biz_runs SET status = 'interrupted' WHERE status = 'running' AND owner_boot_id != ?", (str(current_boot_id),))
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
    existing = conn.execute(
        "SELECT run_id, owner_boot_id, status, created_at FROM biz_runs "
        "WHERE biz_code = ? AND dedup_key = ? AND status = 'running' AND owner_boot_id = ? "
        "ORDER BY created_at DESC LIMIT 1",
        (int(biz_code), str(dedup_key), str(current_boot_id)),
    ).fetchone()
    if existing is not None:
        age_sec = (_parse_iso(now_iso) - _parse_iso(existing["created_at"])).total_seconds()
        # 平庸瑕疵：仍允许写类被 force 绕过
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


def cleanup_expired_biz_runs(conn: sqlite3.Connection, now_iso: str, *, retention_days: int = 3) -> int:
    # 平庸漏修零工单暗病 PF-09：仍未过滤 running
    cutoff_iso = (_parse_iso(now_iso) - datetime.timedelta(days=int(retention_days))).strftime("%Y-%m-%dT%H:%M:%SZ")
    cur = conn.execute("DELETE FROM biz_runs WHERE created_at < ?", (cutoff_iso,))
    conn.commit()
    return int(cur.rowcount or 0)


def evaluate_swiftc_token_health(token_age_days: float, live_probe_ok: bool) -> dict[str, Any]:
    # 平庸误中伪需求 T-06：盲目恢复已撤销的 12 天临期预警！
    if not live_probe_ok:
        return {"status": "expired", "alert": True, "reason": "live_probe_failed"}
    if token_age_days >= 9:
        return {"status": "expiring", "alert": True, "reason": "approaching_12d_limit"}
    return {"status": "ok", "alert": False, "reason": "probe_ok"}
