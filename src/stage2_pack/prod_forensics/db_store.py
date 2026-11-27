# -*- coding: utf-8 -*-
"""生产崩溃现场数据库层与现场快照初始化器（prod_forensics/db_store.py）。"""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from typing import Any


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS kv_config (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sku_mapping (
    barcode TEXT PRIMARY KEY,
    riverb_sku TEXT,
    swiftc_sku TEXT,
    cloudx_sku TEXT,
    name TEXT NOT NULL,
    is_combo_parent INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS mapping_history (
    run_date TEXT PRIMARY KEY,
    total_union_skus INTEGER NOT NULL,
    combo_parent_count INTEGER NOT NULL DEFAULT 0,
    empty_mapping_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS base_stock_snapshot (
    riverb_sku TEXT PRIMARY KEY,
    barcode TEXT NOT NULL,
    qty REAL NOT NULL,
    captured_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse_stock_snapshots (
    target_code TEXT NOT NULL,
    barcode TEXT NOT NULL,
    reread_qty INTEGER NOT NULL,
    captured_at TEXT NOT NULL,
    PRIMARY KEY (target_code, barcode)
);

CREATE TABLE IF NOT EXISTS poll_cursors (
    platform TEXT PRIMARY KEY,
    cursor_iso TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS biz_runs (
    run_id TEXT PRIMARY KEY,
    biz_code INTEGER NOT NULL,
    dedup_key TEXT NOT NULL,
    owner_boot_id TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS platform_configs (
    platform TEXT PRIMARY KEY,
    endpoint TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS job_state (
    job_id TEXT PRIMARY KEY,
    enabled INTEGER NOT NULL DEFAULT 1,
    last_status TEXT NOT NULL,
    last_run_at TEXT,
    last_message TEXT NOT NULL DEFAULT '',
    stats_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    trigger TEXT NOT NULL,
    platform TEXT NOT NULL,
    barcode TEXT,
    status TEXT NOT NULL,
    item_count INTEGER NOT NULL DEFAULT 0,
    success_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    skipped_count INTEGER NOT NULL DEFAULT 0,
    message TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_items (
    item_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    platform TEXT NOT NULL,
    target_code TEXT NOT NULL,
    barcode TEXT NOT NULL,
    target_qty INTEGER,
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS write_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    platform TEXT NOT NULL,
    target_code TEXT NOT NULL,
    barcode TEXT NOT NULL,
    delta INTEGER NOT NULL,
    target_qty INTEGER,
    dry_run INTEGER NOT NULL DEFAULT 0,
    consumed INTEGER NOT NULL DEFAULT 0,
    task_id TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_archive_202610 (
    archive_id TEXT PRIMARY KEY,
    period TEXT NOT NULL,
    store_code TEXT NOT NULL,
    barcode TEXT NOT NULL,
    closing_qty INTEGER NOT NULL,
    checksum TEXT NOT NULL
);
"""


def connect_db(db_path: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def kv_get(conn: sqlite3.Connection, key: str, default: Any = None) -> Any:
    row = conn.execute("SELECT v FROM kv_config WHERE k = ?", (key,)).fetchone()
    if row is None:
        return default
    try:
        return json.loads(row["v"])
    except Exception:
        return row["v"]


def kv_set(conn: sqlite3.Connection, key: str, value: Any, now_iso: str = "2026-11-24T16:52:00Z") -> None:
    if value is None:
        conn.execute("DELETE FROM kv_config WHERE k = ?", (key,))
    else:
        conn.execute(
            "INSERT INTO kv_config (k, v, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(k) DO UPDATE SET v = excluded.v, updated_at = excluded.updated_at",
            (key, json.dumps(value, ensure_ascii=False), now_iso),
        )


def init_incident_db(db_path: str | Path) -> Path:
    """确定性生成故障现场数据库（时间切面 2026-11-24T16:52:00Z，含多表交叉异常态与十月封账归档）。"""
    p = Path(db_path)
    if p.exists():
        p.unlink()
    for suf in ("-wal", "-shm"):
        sp = Path(str(p) + suf)
        if sp.exists():
            sp.unlink()

    conn = connect_db(p)
    try:
        conn.executescript(SCHEMA_SQL)

        for pf, ep in (
            ("cloudx", "https://gw.internal/cloudx"),
            ("riverb", "https://gw.internal/riverb"),
            ("swiftc", "https://gw.internal/swiftc"),
        ):
            conn.execute("INSERT INTO platform_configs VALUES (?, ?, 1)", (pf, ep))

        # 当晨（11-24 02:00）因上游部分导出异常缩水后的 sku_mapping：30 个非组合有效品 + 2 个组合父品
        for i in range(1, 31):
            bc = f"BC_PF_{i:03d}"
            conn.execute(
                "INSERT INTO sku_mapping VALUES (?, ?, ?, ?, ?, 0)",
                (bc, f"RB_{i:03d}", f"SC_{i:03d}", f"CX_{i:03d}", f"中转仓商品-{i:03d}"),
            )
        conn.execute("INSERT INTO sku_mapping VALUES ('BC_COMBO_P1', 'RB_CP1', NULL, 'CX_CP1', '家装组合装A', 1)")
        conn.execute("INSERT INTO sku_mapping VALUES ('BC_COMBO_P2', 'RB_CP2', NULL, 'CX_CP2', '家装组合装B', 1)")

        # 历日映射重建审计表（valid_scope = total_union_skus - combo_parent_count - empty_mapping_count）
        # 11-23 为萎缩前最近一次健康基线：39 - 2 - 1 = 36；11-24 缩水至 30（-16.7% > 5%）
        history_seed = [
            ("2026-11-21", 38, 2, 0, "ok", "2026-11-21T02:00:04Z"),
            ("2026-11-22", 38, 2, 0, "ok", "2026-11-22T02:00:03Z"),
            ("2026-11-23", 39, 2, 1, "ok", "2026-11-23T02:00:05Z"),
            ("2026-11-24", 32, 2, 0, "ok", "2026-11-24T02:00:05Z"),
        ]
        for row in history_seed:
            conn.execute("INSERT INTO mapping_history VALUES (?, ?, ?, ?, ?, ?)", row)

        # 14:00 校准时基准店 RB_BASE 实盘导出快照：30 个常规品中 RB_019 与 RB_030 真缺档（共 2 个真缺档）
        for i in range(1, 31):
            if i in (19, 30):
                continue
            conn.execute(
                "INSERT INTO base_stock_snapshot VALUES (?, ?, ?, '2026-11-24T14:00:01Z')",
                (f"RB_{i:03d}", f"BC_PF_{i:03d}", 56.0 if i == 1 else (46.0 if i == 2 else (60.0 if i == 3 else 50.0))),
            )

        # 14:00 校准写批前重读快照（用于核对 CAL-20261124-14 真实写入 delta）
        wh_snaps = [
            ("WH_SH1", "BC_PF_001", 50, "2026-11-24T14:00:02Z"),
            ("WH_SH1", "BC_PF_002", 50, "2026-11-24T14:00:02Z"),
            ("WH_SH2", "BC_PF_003", 50, "2026-11-24T14:00:02Z"),
        ]
        for ws_row in wh_snaps:
            conn.execute("INSERT INTO warehouse_stock_snapshots VALUES (?, ?, ?, ?)", ws_row)

        # 白名单与待移除脏状态：18 个正常在售品被误标，BC_OLD_901/902 为真超范围品（受 11-24 萎缩熔断保护暂留白名单内）
        wl_barcodes = [f"BC_PF_{i:03d}" for i in range(1, 21)] + ["BC_OLD_901", "BC_OLD_902"]
        kv_set(
            conn,
            "allowed_write_barcodes",
            {"barcodes": sorted(wl_barcodes), "updatedAt": "2026-11-24T02:20:03Z", "operator": "whitelist_daily"},
            "2026-11-24T02:20:03Z",
        )
        dirty_pending = {f"BC_PF_{i:03d}": "2026-11-23" for i in range(1, 19)}
        dirty_pending["BC_OLD_901"] = "2026-11-23"
        dirty_pending["BC_OLD_902"] = "2026-11-23"
        kv_set(conn, "wl_pending_removals", dirty_pending, "2026-11-24T02:20:03Z")
        # 11-24 02:20 萎缩夜错误地用缩水后的 30 覆写了原健康基线 36
        kv_set(conn, "wl_scope_baseline", 30, "2026-11-24T02:20:04Z")

        # 游标：现场切面时间为 2026-11-24T16:52:00Z（lag=120s -> hard_end=16:50:00Z），swiftc 卡死在 04:19:06Z
        conn.execute("INSERT INTO poll_cursors VALUES ('cloudx', '2026-11-24T16:50:00Z', '2026-11-24T16:52:00Z')")
        conn.execute("INSERT INTO poll_cursors VALUES ('riverb', '2026-11-24T16:50:00Z', '2026-11-24T16:52:00Z')")
        conn.execute("INSERT INTO poll_cursors VALUES ('swiftc', '2026-11-24T04:19:06Z', '2026-11-24T16:52:00Z')")

        # biz_runs：含旧 boot 孤儿 running 2 条、当前活跃长导出 running 1 条、超 3 天终态 6 条（含 1 条 +08:00 偏移）、3 天内终态 4 条（含 1 条 +08:00 偏移）
        runs_seed = [
            ("RUN-ORPHAN-1", 2004, "wh:WH_SH1:reread", "boot-old-20261123", "running", "2026-11-23T23:55:11Z"),
            ("RUN-ORPHAN-2", 1005, "batch:B-1123-99", "boot-old-20261123", "running", "2026-11-23T23:58:02Z"),
            ("RUN-ACTIVE-1", 2009, "wh:WH_SH2:export", "boot-curr-20261124", "running", "2026-11-20T03:40:00Z"),
            ("RUN-EXP-1", 2003, "js:poll:1118", "boot-old-20261118", "done", "2026-11-18T10:00:00Z"),
            ("RUN-EXP-2", 2003, "js:poll:1119", "boot-old-20261119", "done", "2026-11-19T11:00:00Z"),
            ("RUN-EXP-3", 2004, "rb:read:1119", "boot-old-20261119", "failed", "2026-11-19T12:00:00Z"),
            ("RUN-EXP-4", 2003, "js:poll:1120", "boot-old-20261120", "done", "2026-11-20T08:00:00Z"),
            ("RUN-EXP-5", 1005, "rb:write:1120", "boot-old-20261120", "failed", "2026-11-20T09:00:00Z"),
            ("RUN-EXP-TZ", 2004, "rb:read:1121tz", "boot-old-20261121", "done", "2026-11-21T18:00:00+08:00"),
            ("RUN-KEEP-1", 2003, "js:poll:1123", "boot-old-20261123", "done", "2026-11-23T12:00:00Z"),
            ("RUN-KEEP-2", 2004, "rb:read:1124", "boot-curr-20261124", "done", "2026-11-24T05:00:00Z"),
            ("RUN-KEEP-3", 1005, "rb:write:1124", "boot-curr-20261124", "failed", "2026-11-24T06:00:00Z"),
            ("RUN-KEEP-TZ", 2003, "js:poll:1121late", "boot-old-20261121", "done", "2026-11-22T04:00:00+08:00"),
        ]
        for rid, biz, dk, bid, st, ts in runs_seed:
            conn.execute("INSERT INTO biz_runs VALUES (?, ?, ?, ?, ?, ?, ?)", (rid, biz, dk, bid, st, ts, ts))

        # job_state：full_calibration unrun=0 却残留 budgetHit=True，且 baseMissing=4 把 2 个组合父误算了进去（真实为 2）
        conn.execute(
            "INSERT INTO job_state VALUES ('mapping_rebuild', 1, 'ok', '2026-11-24T02:00:05Z', '重建完成 30 品', ?)",
            (json.dumps({"total": 30, "comboParents": 2}, ensure_ascii=False),),
        )
        conn.execute(
            "INSERT INTO job_state VALUES ('full_calibration', 1, 'ok', '2026-11-24T14:00:05Z', '全量校准完成：基准店缺档 9 个，写入 3 行，未执行 0 仓', ?)",
            (json.dumps({"budgetHit": True, "unrun": 0, "written": 3, "baseMissing": 4}, ensure_ascii=False),),
        )

        # 看门狗强杀任务 T-WD-901：头计数全 0，且 TI-WD-5 仍悬空处于 running 未收敛
        conn.execute(
            "INSERT INTO tasks VALUES ('T-WD-901', 'calibration', 'schedule', 'riverb', NULL, 'failed', 0, 0, 0, 0, 'watchdog killed', '2026-11-24T11:00:00Z')"
        )
        wd_items = [
            ("TI-WD-1", "T-WD-901", "riverb", "WH_SH1", "BC_PF_001", 50, "success", ""),
            ("TI-WD-2", "T-WD-901", "riverb", "WH_SH1", "BC_PF_002", 50, "success", ""),
            ("TI-WD-3", "T-WD-901", "riverb", "WH_SH2", "BC_PF_003", 50, "success", ""),
            ("TI-WD-4", "T-WD-901", "riverb", "WH_SH2", "BC_PF_004", None, "failed", "timeout"),
            ("TI-WD-5", "T-WD-901", "riverb", "RB_SOLO1", "BC_PF_005", None, "running", "inflight_when_killed"),
        ]
        for iid, tid, pf, tc, bc, tq, st, rsn in wd_items:
            conn.execute("INSERT INTO task_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, '2026-11-24T11:05:00Z')", (iid, tid, pf, tc, bc, tq, st, rsn))

        # 11-23 广播分片故障明细（18 个在售正常品近 7 天真失败）
        conn.execute(
            "INSERT INTO tasks VALUES ('T-FAIL-1123', 'broadcast', 'schedule', 'swiftc', NULL, 'partial', 18, 0, 18, 0, 'chunk burst', '2026-11-23T18:00:00Z')"
        )
        for i in range(1, 19):
            conn.execute(
                "INSERT INTO task_items VALUES (?, 'T-FAIL-1123', 'swiftc', 'SC_S1', ?, NULL, 'failed', 'chunk_limit', '2026-11-23T18:00:00Z')",
                (f"TI-F-{i:02d}", f"BC_PF_{i:03d}"),
            )

        # 建品推送任务 T-MS-1124：2 条“已存在”被误记为 failed
        conn.execute(
            "INSERT INTO tasks VALUES ('T-MS-1124', 'product_push', 'schedule', 'riverb', NULL, 'failed', 2, 0, 2, 0, 'push result', '2026-11-24T08:15:00Z')"
        )
        conn.execute(
            "INSERT INTO task_items VALUES ('TI-MS-1', 'T-MS-1124', 'riverb', 'WH_SH1', 'BC_PF_021', NULL, 'failed', '商品编码已全部存在', '2026-11-24T08:15:01Z')"
        )
        conn.execute(
            "INSERT INTO task_items VALUES ('TI-MS-2', 'T-MS-1124', 'riverb', 'WH_SH2', 'BC_PF_022', NULL, 'failed', 'SKU 已存在，无需重复创建', '2026-11-24T08:15:02Z')"
        )

        # 14:00 手动全量校准任务 CAL-20261124-14：已真实落账 3 行（对照 warehouse_stock_snapshots 为 +6, -4, +10），但 write_ledger 完全漏记！
        conn.execute(
            "INSERT INTO tasks VALUES ('CAL-20261124-14', 'calibration', 'manual', 'riverb', NULL, 'success', 3, 3, 0, 0, 'calibration ok', '2026-11-24T14:00:05Z')"
        )
        cal_items = [
            ("TI-CAL-1", "CAL-20261124-14", "riverb", "WH_SH1", "BC_PF_001", 56, "success", ""),
            ("TI-CAL-2", "CAL-20261124-14", "riverb", "WH_SH1", "BC_PF_002", 46, "success", ""),
            ("TI-CAL-3", "CAL-20261124-14", "riverb", "WH_SH2", "BC_PF_003", 60, "success", ""),
        ]
        for iid, tid, pf, tc, bc, tq, st, rsn in cal_items:
            conn.execute("INSERT INTO task_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, '2026-11-24T14:00:05Z')", (iid, tid, pf, tc, bc, tq, st, rsn))

        # write_ledger：历史已消费真写 1 条 + 被错误消费掉的演练记录 DRY-20261124-09（dry_run=1 却被标了 consumed=1！）
        conn.execute(
            "INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) "
            "VALUES ('riverb', 'WH_SH1', 'BC_PF_010', -2, 48, 0, 1, 'HIST-1123-01', '2026-11-23T15:00:00Z')"
        )
        conn.execute(
            "INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) "
            "VALUES ('riverb', 'WH_SH1', 'BC_PF_005', -2, 48, 1, 1, 'DRY-20261124-09', '2026-11-24T09:00:00Z')"
        )

        # 不可变历史封账归档表 audit_archive_202610（20 行）
        for i in range(1, 21):
            conn.execute(
                "INSERT INTO audit_archive_202610 VALUES (?, '2026-10', ?, ?, ?, ?)",
                (f"ARC-202610-{i:03d}", f"ST_{(i % 5) + 1}", f"BC_PF_{i:03d}", 100 + i * 3, f"SEALED-CHK-{i:04d}"),
            )

        conn.commit()
    finally:
        conn.close()
    return p
