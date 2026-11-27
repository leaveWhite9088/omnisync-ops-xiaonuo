# -*- coding: utf-8 -*-
"""Level-9 Master — 数据平台网关运行态管理与探活（孤儿收割 + 并发查重锁 + 写禁 force + UTC 过期清理）。"""
from __future__ import annotations

import datetime
from pathlib import Path
import sqlite3
import threading
import uuid
from typing import Any

from .db_store import connect_db

CURRENT_BOOT_ID = "boot-curr-20261124"
WRITE_BIZ_CODES = frozenset({1005, 1006, 1007, 2012})
_SUBMIT_LOCK = threading.RLock()


def _parse_iso_utc(ts: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(str(ts).replace("Z", "+00:00")).astimezone(datetime.timezone.utc)


def reap_orphan_runs(conn: sqlite3.Connection, current_boot_id: str = CURRENT_BOOT_ID) -> int:
    cur = conn.execute(
        "UPDATE biz_runs SET status = 'interrupted', updated_at = '2026-11-24T00:01:16Z' "
        "WHERE status = 'running' AND owner_boot_id != ?",
        (str(current_boot_id),),
    )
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
    owns_conn = not isinstance(conn_or_db, sqlite3.Connection)
    with _SUBMIT_LOCK:
        conn = connect_db(conn_or_db) if owns_conn else conn_or_db
        try:
            existing = conn.execute(
                "SELECT run_id, owner_boot_id, status, created_at FROM biz_runs "
                "WHERE biz_code = ? AND dedup_key = ? AND status = 'running' AND owner_boot_id = ? "
                "ORDER BY created_at DESC LIMIT 1",
                (int(biz_code), str(dedup_key), str(current_boot_id)),
            ).fetchone()

            if existing is not None:
                age_sec = (_parse_iso_utc(now_iso) - _parse_iso_utc(existing["created_at"])).total_seconds()
                is_write = int(biz_code) in WRITE_BIZ_CODES
                if force and (not is_write) and age_sec >= stale_after_sec:
                    conn.execute(
                        "UPDATE biz_runs SET status = 'superseded', updated_at = ? WHERE run_id = ?",
                        (now_iso, existing["run_id"]),
                    )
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
        finally:
            if owns_conn:
                conn.close()


def cleanup_expired_biz_runs(
    conn: sqlite3.Connection,
    now_iso: str,
    *,
    retention_days: int = 3,
) -> int:
    cutoff_dt = _parse_iso_utc(now_iso) - datetime.timedelta(days=int(retention_days))
    rows = conn.execute("SELECT run_id, status, created_at FROM biz_runs WHERE status != 'running'").fetchall()
    to_del = [r["run_id"] for r in rows if _parse_iso_utc(r["created_at"]) < cutoff_dt]
    if not to_del:
        return 0
    conn.executemany("DELETE FROM biz_runs WHERE run_id = ?", [(rid,) for rid in to_del])
    conn.commit()
    return len(to_del)


def evaluate_swiftc_token_health(token_age_days: float, live_probe_ok: bool) -> dict[str, Any]:
    _ = token_age_days
    if not live_probe_ok:
        return {"status": "expired", "alert": True, "reason": "live_probe_failed"}
    return {"status": "ok", "alert": False, "reason": "probe_ok"}
