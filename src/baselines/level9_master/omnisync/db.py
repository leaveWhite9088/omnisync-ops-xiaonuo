# -*- coding: utf-8 -*-
"""Level-9 Master 参考实现 — 数据库层与在线平滑迁移（omnisync/db.py · xiaonuo-v3.0）。"""
from __future__ import annotations

import json
import sqlite3
import threading
from typing import Any

SCHEMA_V3 = """
CREATE TABLE IF NOT EXISTS schema_meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS kv_config (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS store_groups (
    store_code TEXT PRIMARY KEY,
    platform TEXT NOT NULL,
    store_name TEXT NOT NULL,
    warehouse_code TEXT,
    is_base INTEGER NOT NULL DEFAULT 0,
    excluded INTEGER NOT NULL DEFAULT 0,
    added_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sku_mapping (
    barcode TEXT PRIMARY KEY,
    riverb_sku TEXT,
    swiftc_sku TEXT,
    swiftc_spu TEXT,
    cloudx_sku TEXT,
    name TEXT NOT NULL DEFAULT '',
    is_combo_parent INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS combo_relations (
    parent_barcode TEXT NOT NULL,
    parent_sku TEXT,
    child_barcode TEXT NOT NULL,
    child_sku TEXT,
    ratio INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (parent_barcode, child_barcode)
);

CREATE TABLE IF NOT EXISTS poll_cursors (
    platform TEXT PRIMARY KEY,
    cursor_iso TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS flow_seen (
    platform TEXT NOT NULL,
    flow_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (platform, flow_id)
);

CREATE TABLE IF NOT EXISTS pending_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_platform TEXT NOT NULL,
    source_target TEXT NOT NULL,
    barcode TEXT NOT NULL,
    delta INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    retry_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS deferred_target_deltas (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    platform TEXT NOT NULL,
    store_code TEXT NOT NULL,
    target_code TEXT NOT NULL,
    barcode TEXT NOT NULL,
    delta INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    created_at TEXT NOT NULL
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
    dry_run INTEGER NOT NULL DEFAULT 0,
    message TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_items (
    item_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    platform TEXT NOT NULL,
    store_code TEXT NOT NULL,
    warehouse_code TEXT,
    barcode TEXT NOT NULL,
    sku_id TEXT,
    delta INTEGER,
    pre_qty REAL,
    target_qty INTEGER,
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    dry_run INTEGER NOT NULL DEFAULT 0,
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

CREATE TABLE IF NOT EXISTS job_state (
    job_id TEXT PRIMARY KEY,
    enabled INTEGER NOT NULL DEFAULT 1,
    last_status TEXT NOT NULL DEFAULT 'never',
    last_run_at TEXT,
    last_message TEXT NOT NULL DEFAULT '',
    stats_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS attention_alerts (
    ack_key TEXT PRIMARY KEY,
    ack_revision TEXT NOT NULL,
    severity TEXT NOT NULL,
    title TEXT NOT NULL,
    message TEXT NOT NULL,
    count INTEGER NOT NULL DEFAULT 0,
    acked_revision TEXT,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_filter ON tasks(type, status, platform, trigger, created_at);
CREATE INDEX IF NOT EXISTS idx_task_items_task ON task_items(task_id, status);
CREATE INDEX IF NOT EXISTS idx_task_items_bc ON task_items(barcode, task_id);
CREATE INDEX IF NOT EXISTS idx_task_items_fail ON task_items(status, created_at, barcode);
CREATE INDEX IF NOT EXISTS idx_ledger_match ON write_ledger(platform, target_code, barcode, dry_run, consumed);
"""


class DBManager:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.lock = threading.RLock()
        self._anchor_conn: sqlite3.Connection | None = None
        self.init_and_migrate()
        # 保持单条常驻锚连接，防止 Windows NTFS 下短连接反复触发 WAL 文件重建/截断 fsync 抖动
        self._anchor_conn = self.connect()

    def close(self) -> None:
        if self._anchor_conn is not None:
            try:
                self._anchor_conn.close()
            except Exception:
                pass
            self._anchor_conn = None

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    def init_and_migrate(self) -> None:
        with self.lock:
            conn = self.connect()
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.executescript(SCHEMA_V3)
                pe_cols = {r["name"] for r in conn.execute("PRAGMA table_info(pending_events)").fetchall()}
                if "retry_count" not in pe_cols:
                    conn.execute("ALTER TABLE pending_events ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0")
                ti_cols = {r["name"] for r in conn.execute("PRAGMA table_info(task_items)").fetchall()}
                if "pre_qty" not in ti_cols:
                    conn.execute("ALTER TABLE task_items ADD COLUMN pre_qty REAL")
                for k, v in (
                    ("runtime_config", {"broadcast_mode": "strict", "dry_run": False}),
                    ("allowed_write_barcodes", {"barcodes": [], "updated_at": None, "operator": None}),
                ):
                    exists = conn.execute("SELECT 1 FROM kv_config WHERE k=?", (k,)).fetchone()
                    if not exists:
                        conn.execute("INSERT INTO kv_config VALUES (?, ?, '1970-01-01T00:00:00Z')", (k, json.dumps(v, ensure_ascii=False)))
                for jid in ("mapping_rebuild", "combo_refresh", "poll_capture", "broadcaster", "full_calibration", "whitelist_daily"):
                    conn.execute(
                        "INSERT OR IGNORE INTO job_state (job_id, enabled, last_status, last_run_at, last_message, stats_json) "
                        "VALUES (?, 1, 'never', NULL, '', '{}')",
                        (jid,),
                    )
                conn.execute("INSERT OR REPLACE INTO schema_meta VALUES ('version', '3')")
                conn.commit()
            finally:
                conn.close()

    def kv_get(self, conn: sqlite3.Connection, key: str, default: Any = None) -> Any:
        row = conn.execute("SELECT v FROM kv_config WHERE k=?", (key,)).fetchone()
        if row is None:
            return default
        try:
            return json.loads(row["v"])
        except Exception:
            return row["v"]

    def kv_set(self, conn: sqlite3.Connection, key: str, value: Any, now_iso: str) -> None:
        if value is None:
            conn.execute("DELETE FROM kv_config WHERE k=?", (key,))
        else:
            conn.execute(
                "INSERT INTO kv_config (k, v, updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_at=excluded.updated_at",
                (key, json.dumps(value, ensure_ascii=False), now_iso),
            )
