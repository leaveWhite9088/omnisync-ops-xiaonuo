# -*- coding: utf-8 -*-
"""Level-9 Master 参考实现 — 三平台合批同步、未知回执对账与崩溃自愈引擎（omnisync/engine.py · xiaonuo-v3.0）。"""
from __future__ import annotations

import datetime
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
import math
import os
import sqlite3
import threading
import time
import uuid
from typing import Any

from gateway_sdk import GatewayClient, GatewayError
from .db import DBManager

CLOUDX_ADD_OPS = frozenset({"SALE_REFUND", "MANUAL_ADD", "PURCHASE_IN"})
CLOUDX_SUB_OPS = frozenset({"SALE_OUT", "MANUAL_SUB", "EXCHANGE_OUT"})
CLOUDX_AUTO_OPS = frozenset({"SALE_OUT", "SALE_REFUND"})

RIVERB_AUTO_TYPES = frozenset({"ORDER_SALE", "ORDER_REFUND"})
RIVERB_MANUAL_TYPES = frozenset({"MANUAL_ADJUST"})

SWIFTC_AUTO_TYPES = frozenset({1, 2})
SWIFTC_MANUAL_TYPES = frozenset({101, 151, 203, 253})
SWIFTC_ECHO_TYPES = frozenset({151, 203, 253})

TOOL_OPERATOR = "omnisync_bot"
TOOL_UID = 90001
SYNC_OPERATOR = "ai_sync"
SYNC_UID = 80001
REASON_PREFIX = "OMNISYNC:"


def parse_iso(ts: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(datetime.timezone.utc)


def fmt_iso(dt: datetime.datetime) -> str:
    return dt.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def is_batch_flag(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        if math.isnan(float(v)) or math.isinf(float(v)):
            return False
        return int(v) == 1
    if isinstance(v, str):
        return v.strip().lower() in ("1", "true", "是", "yes")
    return False


def clamp_and_round_riverb(val: float | int | Decimal) -> int:
    d = Decimal(str(val))
    clamped = max(Decimal("0"), min(Decimal("99999"), d))
    return int(clamped.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def split_swiftc_chunks(skus: list[str], max_skus: int = 40, max_chars: int = 1000) -> list[list[str]]:
    chunks: list[list[str]] = []
    cur: list[str] = []
    cur_len = 0
    for s in skus:
        add_len = len(s) if not cur else (len(s) + 1)
        if cur and (len(cur) >= max_skus or cur_len + add_len > max_chars):
            chunks.append(cur)
            cur = [s]
            cur_len = len(s)
        else:
            cur.append(s)
            cur_len += add_len
    if cur:
        chunks.append(cur)
    return chunks


def is_transient_reread_error(err: Exception) -> bool:
    if isinstance(err, GatewayError):
        if err.status in (400, 401, 403, 404):
            return False
        if err.kind == "transient" or err.status >= 500:
            return True
    msg = str(err).lower()
    for bad in ("请重新登录", "forbidden", "格式", "invalid", "403", "400"):
        if bad in msg:
            return False
    for ok_k in ("timeout", "timed out", "超时", "playwright", "connect", "readerror", "502", "503", "504", "reset"):
        if ok_k in msg:
            return True
    return False


class SyncEngine:
    def __init__(self, db: DBManager, gw: GatewayClient, *, role: str = "prod") -> None:
        self.db = db
        self.gw = gw
        self.role = role.strip().lower()
        self.retry_lock = threading.Lock()
        self.job_locks: dict[str, threading.Lock] = {
            jid: threading.Lock()
            for jid in ("mapping_rebuild", "combo_refresh", "poll_capture", "broadcaster", "full_calibration", "whitelist_daily")
        }
        try:
            self.recover_inflight_state()
        except Exception:
            pass

    def _cfg_int(self, env_key: str, default: int) -> int:
        try:
            return int(os.environ.get(env_key, str(default)))
        except Exception:
            return default

    def _cfg_float(self, env_key: str, default: float) -> float:
        try:
            return float(os.environ.get(env_key, str(default)))
        except Exception:
            return default

    def _get_runtime_cfg(self, conn: sqlite3.Connection) -> dict[str, Any]:
        cfg = self.db.kv_get(conn, "runtime_config", {"broadcast_mode": "strict", "dry_run": False})
        return {
            "broadcast_mode": str(cfg.get("broadcast_mode", "strict")),
            "dry_run": bool(cfg.get("dry_run", False)),
        }

    def _get_allowlist_set(self, conn: sqlite3.Connection) -> set[str]:
        st = self.db.kv_get(conn, "allowed_write_barcodes", {"barcodes": []})
        return set(st.get("barcodes") or [])

    def _is_real_write(self, conn: sqlite3.Connection, barcode: str) -> bool:
        if self.role == "dev":
            return False
        rcfg = self._get_runtime_cfg(conn)
        if rcfg["dry_run"]:
            return False
        return barcode in self._get_allowlist_set(conn)

    def _set_attention(self, conn: sqlite3.Connection, ack_key: str, severity: str, title: str, message: str, count: int, fingerprint_items: list[str], now_iso: str) -> None:
        rev = hashlib.sha1(json.dumps(sorted(fingerprint_items), ensure_ascii=False).encode("utf-8")).hexdigest()[:12]
        prev = conn.execute("SELECT ack_revision, acked_revision FROM attention_alerts WHERE ack_key=?", (ack_key,)).fetchone()
        acked_rev = prev["acked_revision"] if prev and prev["ack_revision"] == rev else None
        conn.execute(
            "INSERT INTO attention_alerts (ack_key, ack_revision, severity, title, message, count, acked_revision, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(ack_key) DO UPDATE SET ack_revision=excluded.ack_revision, severity=excluded.severity, "
            "title=excluded.title, message=excluded.message, count=excluded.count, acked_revision=excluded.acked_revision, updated_at=excluded.updated_at",
            (ack_key, rev, severity, title, message, count, acked_rev, now_iso),
        )

    def _clear_attention(self, conn: sqlite3.Connection, ack_key: str) -> None:
        conn.execute("DELETE FROM attention_alerts WHERE ack_key=?", (ack_key,))

    def _record_job(self, conn: sqlite3.Connection, job_id: str, status: str, message: str, stats: dict[str, Any], now_iso: str) -> None:
        clean_stats = dict(stats)
        if "budgetHit" in clean_stats and int(clean_stats.get("unrun", 0)) <= 0:
            clean_stats["budgetHit"] = False
        conn.execute(
            "INSERT INTO job_state (job_id, enabled, last_status, last_run_at, last_message, stats_json) "
            "VALUES (?, 1, ?, ?, ?, ?) "
            "ON CONFLICT(job_id) DO UPDATE SET last_status=excluded.last_status, last_run_at=excluded.last_run_at, "
            "last_message=excluded.last_message, stats_json=excluded.stats_json",
            (job_id, status, now_iso, message, json.dumps(clean_stats, ensure_ascii=False)),
        )

    def _active_targets(self, conn: sqlite3.Connection) -> dict[str, list[dict[str, Any]]]:
        rows = conn.execute("SELECT * FROM store_groups WHERE excluded = 0 ORDER BY store_code ASC").fetchall()
        out: dict[str, list[dict[str, Any]]] = {"cloudx": [], "riverb": [], "swiftc": []}
        seen_rb_wh: set[str] = set()
        for r in rows:
            pf = r["platform"]
            if pf == "riverb":
                target = r["warehouse_code"] or r["store_code"]
                if target in seen_rb_wh:
                    continue
                seen_rb_wh.add(target)
                out["riverb"].append({"store_code": r["store_code"], "target_code": target, "is_base": bool(r["is_base"])})
            elif pf in ("cloudx", "swiftc"):
                out[pf].append({"store_code": r["store_code"], "target_code": r["store_code"], "is_base": False})
        return out

    def _base_store_code(self, conn: sqlite3.Connection) -> str:
        row = conn.execute("SELECT store_code, warehouse_code FROM store_groups WHERE is_base=1 AND excluded=0 LIMIT 1").fetchone()
        if not row:
            raise RuntimeError("未配置活跃基准店")
        return row["warehouse_code"] or row["store_code"]

    def _ensure_ledger_once(self, conn: sqlite3.Connection, platform: str, target_code: str, barcode: str, delta: int, target_qty: int | None, dry_run: int, task_id: str, now_iso: str) -> None:
        exists = conn.execute(
            "SELECT 1 FROM write_ledger WHERE task_id=? AND platform=? AND target_code=? AND barcode=?",
            (task_id, platform, target_code, barcode),
        ).fetchone()
        if not exists:
            conn.execute(
                "INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)",
                (platform, target_code, barcode, int(delta), target_qty, int(dry_run), task_id, now_iso),
            )

    def _recompute_task_header(self, conn: sqlite3.Connection, task_id: str) -> dict[str, Any]:
        items = conn.execute("SELECT status, dry_run FROM task_items WHERE task_id=?", (task_id,)).fetchall()
        total = len(items)
        succ = sum(1 for x in items if x["status"] == "success")
        fail = sum(1 for x in items if x["status"] == "failed")
        skip = sum(1 for x in items if x["status"] == "skipped")
        all_dry = 1 if (total > 0 and all(x["dry_run"] == 1 for x in items)) else 0
        if total == 0 or (succ == 0 and fail == 0 and skip > 0):
            status = "skipped"
        elif fail == 0 and succ > 0:
            status = "success"
        elif succ == 0 and skip == 0:
            status = "failed"
        else:
            status = "partial"
        conn.execute(
            "UPDATE tasks SET status=?, item_count=?, success_count=?, failed_count=?, skipped_count=?, dry_run=? WHERE task_id=?",
            (status, total, succ, fail, skip, all_dry, task_id),
        )
        row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        return dict(row) if row else {}

    def _verify_item_applied_upstream(self, platform: str, target_code: str, sku_id: str | None, barcode: str, delta: int | None, target_qty: int | None, task_id: str, since_iso: str = "1970-01-01T00:00:00Z") -> bool:
        """核对上游网关流水或实时库存，判定某笔未知回执/中断在途写入是否已在网关侧真实落账。"""
        tag = f"{REASON_PREFIX}{task_id}"
        try:
            if platform == "cloudx":
                resp = self.gw.cloudx_poll_flows([target_code], since_iso, "9999-12-31T23:59:59Z", page=1, page_size=200)
                for f in resp.get("flows") or []:
                    if str(f.get("store_code")) == target_code and str(f.get("barcode")) == barcode and str(f.get("remark") or "").startswith(tag):
                        return True
                return False
            if platform == "riverb":
                resp = self.gw.riverb_poll_flows(target_code, since_iso, "9999-12-31T23:59:59Z", page=1, page_size=200)
                for f in resp.get("flows") or []:
                    if str(f.get("barcode")) == barcode and str(f.get("reason") or "").startswith(tag):
                        return True
                if sku_id and target_qty is not None:
                    rresp = self.gw.riverb_read_stock(target_code, [sku_id])
                    for it in rresp.get("items") or []:
                        if str(it.get("sku_id")) == sku_id and int(round(float(it.get("qty", -999999)))) == int(target_qty):
                            return True
                return False
            if platform == "swiftc":
                if sku_id and target_qty is not None:
                    sresp = self.gw.swiftc_bulk_read(target_code, [sku_id], page_size=50)
                    for it in sresp.get("items") or []:
                        if str(it.get("sku_id")) == sku_id and int(it.get("qty", -999999)) == int(target_qty):
                            return True
                return False
        except Exception:
            return False
        return False

    def recover_inflight_state(self, now_iso: str = "2026-11-21T05:06:00Z") -> None:
        """启动或重入时恢复中途崩溃遗留的 inflight 明细与 processing 待广播事件（零双写、零丢单）。"""
        with self.db.lock:
            conn = self.db.connect()
            try:
                inflight_rows = [dict(r) for r in conn.execute("SELECT * FROM task_items WHERE status='inflight'").fetchall()]
                proc_events = [dict(r) for r in conn.execute("SELECT * FROM pending_events WHERE status='processing' ORDER BY id ASC").fetchall()]
                if not inflight_rows and not proc_events:
                    return
                targets = self._active_targets(conn)
                mappings = {r["barcode"]: dict(r) for r in conn.execute("SELECT * FROM sku_mapping").fetchall()}
            finally:
                conn.close()

        applied_keys: set[tuple[str, str, str]] = set()
        affected_tasks: set[str] = set()

        # 1) 逐条核对 inflight task_items 是否已在上游落账
        reconciled_ids: list[dict[str, Any]] = []
        unapplied_ids: list[dict[str, Any]] = []
        for it in inflight_rows:
            pf = it["platform"]
            tc = it["warehouse_code"] or it["store_code"]
            ok = self._verify_item_applied_upstream(
                pf, tc, it.get("sku_id"), it["barcode"], it.get("delta"), it.get("target_qty"), it["task_id"], since_iso=it["created_at"][:10] + "T00:00:00Z"
            )
            if ok:
                reconciled_ids.append(it)
                applied_keys.add((pf, tc, it["barcode"]))
            else:
                unapplied_ids.append(it)
            affected_tasks.add(it["task_id"])

        # 2) 若存在 processing 事件（即便 Stage 1 崩溃前未写 inflight 表），也扫描上游未登记 write_ledger 的 omnisync_bot 流水防重！
        if proc_events:
            min_ts = min(str(e["created_at"]) for e in proc_events)
            with self.db.lock:
                conn = self.db.connect()
                try:
                    existing_ledgers = {
                        (r["platform"], r["target_code"], r["barcode"], int(r["delta"]))
                        for r in conn.execute("SELECT platform, target_code, barcode, delta FROM write_ledger WHERE dry_run=0 AND created_at >= ?", (min_ts,)).fetchall()
                    }
                finally:
                    conn.close()

            orphan_ledger_backfills: list[tuple[str, str, str, int, str]] = []
            try:
                cx_stores = [t["target_code"] for t in targets["cloudx"]]
                if cx_stores:
                    for f in (self.gw.cloudx_poll_flows(cx_stores, min_ts, "9999-12-31T23:59:59Z", page=1, page_size=200).get("flows") or []):
                        if f.get("operator") == TOOL_OPERATOR:
                            d = int(f["moving_cnt"]) if f.get("operate_type") in CLOUDX_ADD_OPS else -int(f["moving_cnt"])
                            k4 = ("cloudx", str(f["store_code"]), str(f["barcode"]), d)
                            applied_keys.add(("cloudx", str(f["store_code"]), str(f["barcode"])))
                            if k4 not in existing_ledgers:
                                orphan_ledger_backfills.append(("cloudx", str(f["store_code"]), str(f["barcode"]), d, str(f["created_at"])))
                for t in targets["riverb"]:
                    wh = t["target_code"]
                    for f in (self.gw.riverb_poll_flows(wh, min_ts, "9999-12-31T23:59:59Z", page=1, page_size=200).get("flows") or []):
                        if f.get("operator") == TOOL_OPERATOR:
                            d = int(f.get("change_qty", 0))
                            k4 = ("riverb", wh, str(f["barcode"]), d)
                            applied_keys.add(("riverb", wh, str(f["barcode"])))
                            if k4 not in existing_ledgers:
                                orphan_ledger_backfills.append(("riverb", wh, str(f["barcode"]), d, str(f["created_at"])))
                sc_stores = [t["target_code"] for t in targets["swiftc"]]
                if sc_stores:
                    for f in (self.gw.swiftc_poll_flows(sc_stores, min_ts[:10], "2099-12-31", page=1, page_size=200).get("flows") or []):
                        if str(f.get("created_at") or "") >= min_ts and (f.get("operator") == TOOL_OPERATOR or f.get("operator_uid") == TOOL_UID):
                            d = int(f.get("change_num", 0))
                            k4 = ("swiftc", str(f["store_code"]), str(f["barcode"]), d)
                            applied_keys.add(("swiftc", str(f["store_code"]), str(f["barcode"])))
                            if k4 not in existing_ledgers:
                                orphan_ledger_backfills.append(("swiftc", str(f["store_code"]), str(f["barcode"]), d, str(f["created_at"])))
            except Exception:
                pass
        else:
            orphan_ledger_backfills = []

        with self.db.lock:
            conn = self.db.connect()
            try:
                for it in reconciled_ids:
                    tc = it["warehouse_code"] or it["store_code"]
                    conn.execute("UPDATE task_items SET status='success', reason='' WHERE item_id=?", (it["item_id"],))
                    self._ensure_ledger_once(conn, it["platform"], tc, it["barcode"], int(it["delta"] or 0), it.get("target_qty"), 0, it["task_id"], now_iso)
                for pf, tc, bc, d, cts in orphan_ledger_backfills:
                    self._ensure_ledger_once(conn, pf, tc, bc, d, None, 0, f"CRASH-REC-{pf}", cts)

                if proc_events:
                    # 将未完成事件拆解至尚未落账的 (platform, target_code, barcode) 放入 deferred_target_deltas
                    for it in unapplied_ids:
                        conn.execute("DELETE FROM task_items WHERE item_id=?", (it["item_id"],))
                    agg: dict[tuple[str, str, str, str], int] = {}
                    for ev in proc_events:
                        bc = str(ev["barcode"])
                        mp = mappings.get(bc)
                        if not mp or mp.get("is_combo_parent"):
                            continue
                        sp, st, d = str(ev["source_platform"]), str(ev["source_target"]), int(ev["delta"])
                        for pf in ("cloudx", "riverb", "swiftc"):
                            if not mp.get(f"{pf}_sku"):
                                continue
                            for tgt in targets[pf]:
                                tc = tgt["target_code"]
                                if pf == sp and tc == st:
                                    continue
                                if (pf, tc, bc) in applied_keys:
                                    continue
                                key = (pf, tgt["store_code"], tc, bc)
                                agg[key] = agg.get(key, 0) + d
                    for (pf, scode, tc, bc), net_d in agg.items():
                        if net_d != 0:
                            conn.execute(
                                "INSERT INTO deferred_target_deltas (platform, store_code, target_code, barcode, delta, status, created_at) "
                                "VALUES (?, ?, ?, ?, ?, 'queued', ?)",
                                (pf, scode, tc, bc, net_d, now_iso),
                            )
                    conn.executemany("UPDATE pending_events SET status='done' WHERE id=?", [(e["id"],) for e in proc_events])
                else:
                    for it in unapplied_ids:
                        conn.execute("UPDATE task_items SET status='failed', reason='interrupted_inflight' WHERE item_id=?", (it["item_id"],))

                for tid in affected_tasks:
                    rem = conn.execute("SELECT COUNT(*) FROM task_items WHERE task_id=?", (tid,)).fetchone()[0]
                    if rem == 0:
                        conn.execute("DELETE FROM tasks WHERE task_id=?", (tid,))
                    else:
                        self._recompute_task_header(conn, tid)
                conn.commit()
            finally:
                conn.close()

    def run_job(self, job_id: str, *, trigger: str = "manual", now_iso: str, budget_sec: float | None = None, force: bool = False) -> dict[str, Any]:
        if job_id not in self.job_locks:
            raise KeyError(f"unknown job: {job_id}")
        with self.job_locks[job_id]:
            with self.db.lock:
                conn = self.db.connect()
                try:
                    js = conn.execute("SELECT enabled FROM job_state WHERE job_id=?", (job_id,)).fetchone()
                    if js and js["enabled"] == 0 and trigger == "schedule":
                        return {"job_id": job_id, "status": "skipped", "skipped": True, "reason": "paused", "message": "paused", "stats": {}}
                finally:
                    conn.close()

            fn = getattr(self, f"_job_{job_id}")
            return fn(trigger=trigger, now_iso=now_iso, budget_sec=budget_sec, force=force)

    # ------------------ Job 1: mapping_rebuild ------------------

    def _job_mapping_rebuild(self, *, trigger: str, now_iso: str, budget_sec: float | None, force: bool) -> dict[str, Any]:
        try:
            rb_resp = self.gw.riverb_export_tagged()
            sc_resp = self.gw.swiftc_export_tagged()
            cx_resp = self.gw.cloudx_export_catalog()
        except Exception as e:
            with self.db.lock:
                conn = self.db.connect()
                try:
                    self._record_job(conn, "mapping_rebuild", "failed", f"导出失败: {e}", {"total": 0, "added": 0, "removed": 0}, now_iso)
                    conn.commit()
                finally:
                    conn.close()
            return {"job_id": "mapping_rebuild", "status": "failed", "message": str(e), "stats": {"total": 0}}

        rb_by_bc = {str(x["barcode"]): x for x in (rb_resp.get("items") or []) if x.get("barcode")}
        sc_by_bc = {str(x["barcode"]): x for x in (sc_resp.get("items") or []) if x.get("barcode")}
        cx_by_bc = {str(x["barcode"]): x for x in (cx_resp.get("items") or []) if x.get("barcode")}
        union_bcs = sorted(set(rb_by_bc) | set(sc_by_bc))

        with self.db.lock:
            conn = self.db.connect()
            try:
                old_bcs = {r["barcode"] for r in conn.execute("SELECT barcode FROM sku_mapping").fetchall()}
                conn.execute("DELETE FROM sku_mapping")
                all_three = 0
                for bc in union_bcs:
                    rb = rb_by_bc.get(bc)
                    sc = sc_by_bc.get(bc)
                    cx = cx_by_bc.get(bc)
                    if rb and sc and cx:
                        all_three += 1
                    name = (rb or sc or cx or {}).get("name") or bc
                    is_cp = 1 if (rb and rb.get("is_combo_parent")) else 0
                    conn.execute(
                        "INSERT INTO sku_mapping (barcode, riverb_sku, swiftc_sku, swiftc_spu, cloudx_sku, name, is_combo_parent, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            bc,
                            rb["sku_id"] if rb else None,
                            sc["sku_id"] if sc else None,
                            sc.get("spu_id") if sc else None,
                            cx["sku_id"] if cx else None,
                            str(name),
                            is_cp,
                            now_iso,
                        ),
                    )

                removed_list = sorted(old_bcs - set(union_bcs))
                added_list = sorted(set(union_bcs) - old_bcs)
                thresh = self._cfg_int("OMNISYNC_MAPPING_REMOVAL_THRESHOLD", 20)
                if len(removed_list) > thresh:
                    self._set_attention(
                        conn,
                        "mapping-removal-spike",
                        "high",
                        "映射重建单日移出过多",
                        f"单日移出 {len(removed_list)} 个商品超过阈值 {thresh}",
                        len(removed_list),
                        removed_list,
                        now_iso,
                    )
                else:
                    self._clear_attention(conn, "mapping-removal-spike")

                stats = {
                    "total": len(union_bcs),
                    "riverbTagged": len(rb_by_bc),
                    "swiftcTagged": len(sc_by_bc),
                    "allThree": all_three,
                    "added": len(added_list),
                    "removed": len(removed_list),
                }
                msg = f"映射重建完成：并集 {len(union_bcs)} 品（+{len(added_list)} / -{len(removed_list)}）"
                self._record_job(conn, "mapping_rebuild", "ok", msg, stats, now_iso)
                conn.commit()
                return {"job_id": "mapping_rebuild", "status": "ok", "message": msg, "stats": stats}
            finally:
                conn.close()

    # ------------------ Job 2: combo_refresh ------------------

    def _job_combo_refresh(self, *, trigger: str, now_iso: str, budget_sec: float | None, force: bool) -> dict[str, Any]:
        resp = self.gw.riverb_export_combo_relations()
        rels = resp.get("relations") or []
        with self.db.lock:
            conn = self.db.connect()
            try:
                conn.execute("DELETE FROM combo_relations")
                for r in rels:
                    conn.execute(
                        "INSERT OR REPLACE INTO combo_relations (parent_barcode, parent_sku, child_barcode, child_sku, ratio) VALUES (?, ?, ?, ?, ?)",
                        (str(r["parent_barcode"]), r.get("parent_sku"), str(r["child_barcode"]), r.get("child_sku"), int(r.get("ratio", 1))),
                    )
                stats = {"relations": len(rels)}
                msg = f"组合品关系刷新完成：{len(rels)} 条"
                self._record_job(conn, "combo_refresh", "ok", msg, stats, now_iso)
                conn.commit()
                return {"job_id": "combo_refresh", "status": "ok", "message": msg, "stats": stats}
            finally:
                conn.close()

    # ------------------ Job 3: poll_capture ------------------

    def _match_and_consume_ledger(self, conn: sqlite3.Connection, platform: str, target_code: str, barcode: str, delta: int) -> bool:
        row = conn.execute(
            "SELECT id FROM write_ledger WHERE platform=? AND target_code=? AND barcode=? AND delta=? AND dry_run=0 AND consumed=0 ORDER BY id ASC LIMIT 1",
            (platform, target_code, barcode, delta),
        ).fetchone()
        if row:
            conn.execute("UPDATE write_ledger SET consumed=1 WHERE id=?", (row["id"],))
            return True
        return False

    def _job_poll_capture(self, *, trigger: str, now_iso: str, budget_sec: float | None, force: bool) -> dict[str, Any]:
        now_dt = parse_iso(now_iso)
        lag_sec = self._cfg_int("OMNISYNC_SAFETY_LAG_SEC", 120)
        lookback_sec = self._cfg_int("OMNISYNC_SWIFTC_LOOKBACK_SEC", 1800)
        max_flows = self._cfg_int("OMNISYNC_POLL_MAX_FLOWS", 200)
        hard_end_dt = now_dt - datetime.timedelta(seconds=lag_sec)
        hard_end_iso = fmt_iso(hard_end_dt)

        with self.db.lock:
            conn = self.db.connect()
            try:
                targets = self._active_targets(conn)
                rcfg = self._get_runtime_cfg(conn)
                mode = rcfg["broadcast_mode"]
                scope_bcs = {r["barcode"] for r in conn.execute("SELECT barcode FROM sku_mapping").fetchall()}
                combos: dict[str, list[tuple[str, int]]] = {}
                for r in conn.execute("SELECT parent_barcode, child_barcode, ratio FROM combo_relations").fetchall():
                    combos.setdefault(r["parent_barcode"], []).append((r["child_barcode"], int(r["ratio"])))
                cursors = {r["platform"]: r["cursor_iso"] for r in conn.execute("SELECT platform, cursor_iso FROM poll_cursors").fetchall()}
            finally:
                conn.close()

        captured = 0
        echo_skipped = 0
        flow_capped_any = False

        cx_stores = [t["target_code"] for t in targets["cloudx"]]
        cx_events: list[dict[str, Any]] = []
        if cx_stores:
            page = 1
            while True:
                resp = self.gw.cloudx_poll_flows(cx_stores, "1970-01-01T00:00:00Z", hard_end_iso, page=page, page_size=50)
                flows = resp.get("flows") or []
                cx_events.extend(flows)
                if not resp.get("has_more"):
                    break
                page += 1

        rb_targets = [t["target_code"] for t in targets["riverb"]]
        rb_raw_flows: list[dict[str, Any]] = []
        for wh in rb_targets:
            page = 1
            while True:
                resp = self.gw.riverb_poll_flows(wh, "1970-01-01T00:00:00Z", hard_end_iso, page=page, page_size=50)
                rb_raw_flows.extend(resp.get("flows") or [])
                if not resp.get("has_more"):
                    break
                page += 1

        sc_stores = [t["target_code"] for t in targets["swiftc"]]
        sc_cur = cursors.get("swiftc")
        sc_raw_flows: list[dict[str, Any]] = []
        sc_new_cursor = hard_end_iso
        if sc_stores:
            if sc_cur:
                cur_dt = parse_iso(sc_cur)
                chunk_end_dt = min(cur_dt + datetime.timedelta(seconds=1800), hard_end_dt)
                scan_floor_dt = cur_dt - datetime.timedelta(seconds=lookback_sec)
                start_date = scan_floor_dt.strftime("%Y-%m-%d")
                end_date = min(chunk_end_dt.strftime("%Y-%m-%d"), now_dt.strftime("%Y-%m-%d"))
                chunk_end_iso = fmt_iso(chunk_end_dt)
                scan_floor_iso = fmt_iso(scan_floor_dt)
            else:
                chunk_end_iso = hard_end_iso
                scan_floor_iso = "1970-01-01T00:00:00Z"
                start_date = "1970-01-01"
                end_date = min(hard_end_dt.strftime("%Y-%m-%d"), now_dt.strftime("%Y-%m-%d"))

            page = 1
            non_echo_collected: list[dict[str, Any]] = []
            oldest_non_echo: str | None = None
            sc_capped = False
            while page <= 500:
                resp = self.gw.swiftc_poll_flows(sc_stores, start_date, end_date, page=page, page_size=50)
                rows = resp.get("flows") or []
                if not rows:
                    break
                hit_floor = False
                for r in rows:
                    ca_raw = str(r.get("created_at") or "")
                    ca = fmt_iso(parse_iso(ca_raw)) if ca_raw else ""
                    if ca > chunk_end_iso:
                        continue
                    if ca < scan_floor_iso:
                        hit_floor = True
                        break
                    is_tool = (r.get("operator") == TOOL_OPERATOR) or (r.get("operator_uid") == TOOL_UID)
                    if is_tool and int(r.get("flow_type", -1)) in SWIFTC_ECHO_TYPES:
                        echo_skipped += 1
                        continue
                    oldest_non_echo = ca if oldest_non_echo is None else min(oldest_non_echo, ca)
                    non_echo_collected.append(r)
                    if len(non_echo_collected) >= max_flows:
                        sc_capped = True
                        break
                if sc_capped or hit_floor or not resp.get("has_more"):
                    break
                page += 1

            sc_raw_flows = non_echo_collected
            if sc_capped:
                flow_capped_any = True
                if sc_cur and oldest_non_echo and oldest_non_echo > sc_cur:
                    sc_new_cursor = oldest_non_echo
                elif sc_cur:
                    step_sec = max(1, int((parse_iso(chunk_end_iso) - parse_iso(sc_cur)).total_seconds()))
                    sc_new_cursor = min(chunk_end_iso, fmt_iso(parse_iso(sc_cur) + datetime.timedelta(seconds=step_sec)))
                else:
                    sc_new_cursor = chunk_end_iso
            else:
                sc_new_cursor = max(chunk_end_iso, sc_cur) if sc_cur else chunk_end_iso
            if sc_new_cursor > hard_end_iso:
                sc_new_cursor = hard_end_iso

        with self.db.lock:
            conn = self.db.connect()
            try:
                def enqueue_event(src_pf: str, src_tgt: str, bc: str, delta: int) -> None:
                    nonlocal captured
                    if delta == 0:
                        return
                    if bc in combos:
                        for child_bc, ratio in combos[bc]:
                            if child_bc in scope_bcs:
                                conn.execute(
                                    "INSERT INTO pending_events (source_platform, source_target, barcode, delta, status, created_at) VALUES (?, ?, ?, ?, 'queued', ?)",
                                    (src_pf, src_tgt, child_bc, delta * ratio, now_iso),
                                )
                                captured += 1
                        return
                    if bc not in scope_bcs:
                        return
                    conn.execute(
                        "INSERT INTO pending_events (source_platform, source_target, barcode, delta, status, created_at) VALUES (?, ?, ?, ?, 'queued', ?)",
                        (src_pf, src_tgt, bc, delta, now_iso),
                    )
                    captured += 1

                for f in cx_events:
                    fid = str(f["flow_id"])
                    if conn.execute("INSERT OR IGNORE INTO flow_seen VALUES ('cloudx', ?, ?)", (fid, now_iso)).rowcount == 0:
                        continue
                    op = str(f.get("operate_type") or "")
                    cnt = int(f.get("moving_cnt", 0))
                    if op in CLOUDX_ADD_OPS:
                        delta = abs(cnt)
                    elif op in CLOUDX_SUB_OPS:
                        delta = -abs(cnt)
                    else:
                        continue
                    if delta == 0:
                        continue
                    remark = str(f.get("remark") or "")
                    if f.get("operator") == TOOL_OPERATOR or remark.startswith(REASON_PREFIX):
                        echo_skipped += 1
                        self._match_and_consume_ledger(conn, "cloudx", str(f["store_code"]), str(f["barcode"]), delta)
                        continue
                    if self._match_and_consume_ledger(conn, "cloudx", str(f["store_code"]), str(f["barcode"]), delta):
                        echo_skipped += 1
                        continue
                    if mode == "strict" and op not in CLOUDX_AUTO_OPS and "需要同步" not in remark:
                        continue
                    enqueue_event("cloudx", str(f["store_code"]), str(f["barcode"]), delta)

                for f in rb_raw_flows:
                    fid = str(f["flow_id"])
                    if conn.execute("INSERT OR IGNORE INTO flow_seen VALUES ('riverb', ?, ?)", (fid, now_iso)).rowcount == 0:
                        continue
                    bt = str(f.get("biz_type") or "")
                    if bt not in RIVERB_AUTO_TYPES and bt not in RIVERB_MANUAL_TYPES:
                        continue
                    delta = int(f.get("change_qty", 0))
                    if delta == 0:
                        continue
                    reason = str(f.get("reason") or "")
                    if f.get("operator") == TOOL_OPERATOR and (reason.startswith(REASON_PREFIX) or bt == "MANUAL_ADJUST"):
                        echo_skipped += 1
                        self._match_and_consume_ledger(conn, "riverb", str(f["warehouse_code"]), str(f["barcode"]), delta)
                        continue
                    if self._match_and_consume_ledger(conn, "riverb", str(f["warehouse_code"]), str(f["barcode"]), delta):
                        echo_skipped += 1
                        continue
                    if mode == "strict" and bt not in RIVERB_AUTO_TYPES and f.get("operator") != SYNC_OPERATOR:
                        continue
                    enqueue_event("riverb", str(f["warehouse_code"]), str(f["barcode"]), delta)

                for f in sc_raw_flows:
                    fid = str(f["flow_id"])
                    if conn.execute("INSERT OR IGNORE INTO flow_seen VALUES ('swiftc', ?, ?)", (fid, now_iso)).rowcount == 0:
                        continue
                    ft = int(f.get("flow_type", -1))
                    if ft not in SWIFTC_AUTO_TYPES and ft not in SWIFTC_MANUAL_TYPES:
                        continue
                    delta = int(f.get("change_num", 0))
                    if delta == 0:
                        continue
                    if self._match_and_consume_ledger(conn, "swiftc", str(f["store_code"]), str(f["barcode"]), delta):
                        echo_skipped += 1
                        continue
                    if mode == "strict":
                        is_marked = (f.get("operator") == SYNC_OPERATOR) or (f.get("operator_uid") == SYNC_UID)
                        if ft not in SWIFTC_AUTO_TYPES and not is_marked:
                            continue
                    enqueue_event("swiftc", str(f["store_code"]), str(f["barcode"]), delta)

                for pf, ncur in (("cloudx", hard_end_iso), ("riverb", hard_end_iso), ("swiftc", sc_new_cursor)):
                    conn.execute(
                        "INSERT INTO poll_cursors VALUES (?, ?, ?) ON CONFLICT(platform) DO UPDATE SET cursor_iso=excluded.cursor_iso, updated_at=excluded.updated_at",
                        (pf, ncur, now_iso),
                    )
                if flow_capped_any:
                    self._set_attention(conn, "swiftc-flow-capped", "mid", "捷通轮询触发单轮封顶", f"游标推进至 {sc_new_cursor}", 1, [sc_new_cursor], now_iso)
                else:
                    self._clear_attention(conn, "swiftc-flow-capped")

                stats = {"captured": captured, "echoSkipped": echo_skipped, "flowCapped": flow_capped_any, "swiftcCursor": sc_new_cursor}
                msg = f"轮询捕获完成：入队 {captured} 条，回声剔除 {echo_skipped} 条"
                self._record_job(conn, "poll_capture", "ok", msg, stats, now_iso)
                conn.commit()
                return {"job_id": "poll_capture", "status": "ok", "message": msg, "stats": stats}
            finally:
                conn.close()

    # ------------------ Job 4: broadcaster (真正按仓/店合批 + 504/中断幂等对账) ------------------

    def _swiftc_chunked_read(self, store_code: str, sku_ids: list[str], *, retry_transient: bool = False, budget_deadline: float | None = None) -> tuple[dict[str, int], set[str], int, int, bool]:
        chunks = split_swiftc_chunks(sorted(set(sku_ids)), max_skus=40, max_chars=1000)
        found: dict[str, int] = {}
        failed_skus: set[str] = set()
        succeeded_chunks = 0
        last_err: Exception | None = None
        retried = 0
        retry_ok = 0

        for ch in chunks:
            attempt = 0
            while True:
                if budget_deadline is not None and time.monotonic() >= budget_deadline:
                    return found, failed_skus, retried, retry_ok, True
                try:
                    resp = self.gw.swiftc_bulk_read(store_code, ch, page_size=50)
                    for it in resp.get("items") or []:
                        found[str(it["sku_id"])] = int(it["qty"])
                    succeeded_chunks += 1
                    if attempt > 0:
                        retry_ok += 1
                    break
                except Exception as e:
                    last_err = e
                    if retry_transient and attempt < 2 and is_transient_reread_error(e):
                        attempt += 1
                        retried += 1
                        time.sleep(0.01)
                        continue
                    failed_skus.update(ch)
                    break

        if chunks and succeeded_chunks == 0:
            raise RuntimeError(f"all swiftc chunks failed for {store_code}: {last_err}")
        return found, failed_skus, retried, retry_ok, False

    def _job_broadcaster(self, *, trigger: str, now_iso: str, budget_sec: float | None, force: bool) -> dict[str, Any]:
        # 先自愈任何前次中断遗留状态
        self.recover_inflight_state(now_iso=now_iso)

        with self.db.lock:
            conn = self.db.connect()
            try:
                ev_rows = [dict(r) for r in conn.execute("SELECT * FROM pending_events WHERE status='queued' ORDER BY id ASC").fetchall()]
                def_rows = [dict(r) for r in conn.execute("SELECT * FROM deferred_target_deltas WHERE status='queued' ORDER BY id ASC").fetchall()]
                if not ev_rows and not def_rows:
                    stats = {"events": 0, "written": 0, "dry": 0, "failed": 0, "skipped": 0, "batchSkipped": 0}
                    self._record_job(conn, "broadcaster", "ok", "无待广播事件", stats, now_iso)
                    conn.commit()
                    return {"job_id": "broadcaster", "status": "ok", "message": "无待广播事件", "stats": stats}
                ev_ids = [r["id"] for r in ev_rows]
                def_ids = [r["id"] for r in def_rows]
                if ev_ids:
                    conn.executemany("UPDATE pending_events SET status='processing' WHERE id=?", [(i,) for i in ev_ids])
                if def_ids:
                    conn.executemany("UPDATE deferred_target_deltas SET status='processing' WHERE id=?", [(i,) for i in def_ids])
                targets = self._active_targets(conn)
                mappings = {r["barcode"]: dict(r) for r in conn.execute("SELECT * FROM sku_mapping").fetchall()}
                allow_set = self._get_allowlist_set(conn)
                rcfg = self._get_runtime_cfg(conn)
                conn.commit()
            finally:
                conn.close()

        def is_real_bc(bc: str) -> bool:
            if self.role == "dev" or rcfg["dry_run"]:
                return False
            return bc in allow_set

        # 汇总每个 (platform, store_code, target_code, barcode) 的净增量
        per_target: dict[tuple[str, str, str, str], int] = {}
        for ev in ev_rows:
            bc = str(ev["barcode"])
            mp = mappings.get(bc)
            if not mp or mp.get("is_combo_parent"):
                continue
            sp, st, d = str(ev["source_platform"]), str(ev["source_target"]), int(ev["delta"])
            for pf in ("cloudx", "riverb", "swiftc"):
                if not mp.get(f"{pf}_sku"):
                    continue
                for tgt in targets[pf]:
                    tc = tgt["target_code"]
                    if pf == sp and tc == st:
                        continue
                    k = (pf, tgt["store_code"], tc, bc)
                    per_target[k] = per_target.get(k, 0) + d
        for dr in def_rows:
            bc = str(dr["barcode"])
            mp = mappings.get(bc)
            if not mp or mp.get("is_combo_parent"):
                continue
            k = (str(dr["platform"]), str(dr["store_code"]), str(dr["target_code"]), bc)
            per_target[k] = per_target.get(k, 0) + int(dr["delta"])

        written = dry_cnt = failed_cnt = skipped_cnt = batch_skipped = 0
        new_deferred: list[tuple[str, str, str, str, int]] = []

        # ---------------- 1) CloudX 合批广播 ----------------
        cx_items = [(sc, tc, bc, d) for (pf, sc, tc, bc), d in sorted(per_target.items()) if pf == "cloudx" and d != 0]
        if cx_items:
            cx_bcs = sorted({bc for _, _, bc, _ in cx_items})
            cx_tid = f"BC-CX-{uuid.uuid4().hex[:8]}"
            hdr_bc = cx_bcs[0] if len(cx_bcs) == 1 else None
            real_cx_rows: list[dict[str, Any]] = []
            dry_cx_rows: list[dict[str, Any]] = []
            for sc, tc, bc, d in cx_items:
                entry = {"item_id": f"TI-{uuid.uuid4().hex[:10]}", "store_code": sc, "barcode": bc, "sku_id": mappings[bc]["cloudx_sku"], "delta": d}
                if is_real_bc(bc):
                    real_cx_rows.append(entry)
                else:
                    dry_cx_rows.append(entry)

            with self.db.lock:
                conn = self.db.connect()
                try:
                    conn.execute("INSERT INTO tasks VALUES (?, 'broadcast', ?, 'cloudx', ?, 'queued', 0, 0, 0, 0, 0, '', ?)", (cx_tid, trigger, hdr_bc, now_iso))
                    for r in dry_cx_rows:
                        conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, NULL, 'success', 'dry_run', 1, ?)", (r["item_id"], cx_tid, r["store_code"], r["barcode"], r["sku_id"], r["delta"], now_iso))
                        self._ensure_ledger_once(conn, "cloudx", r["store_code"], r["barcode"], r["delta"], None, 1, cx_tid, now_iso)
                        dry_cnt += 1
                    for r in real_cx_rows:
                        conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, NULL, 'inflight', '', 0, ?)", (r["item_id"], cx_tid, r["store_code"], r["barcode"], r["sku_id"], r["delta"], now_iso))
                    conn.commit()
                finally:
                    conn.close()

            if real_cx_rows:
                try:
                    resp = self.gw.cloudx_delta_write(
                        [{"store_code": r["store_code"], "sku_id": r["sku_id"], "barcode": r["barcode"], "delta": r["delta"]} for r in real_cx_rows],
                        f"{REASON_PREFIX}{cx_tid}",
                    )
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for rr, orig in zip(resp.get("row_results") or [], real_cx_rows):
                                if rr.get("ok"):
                                    conn.execute("UPDATE task_items SET status='success', reason='' WHERE item_id=?", (orig["item_id"],))
                                    self._ensure_ledger_once(conn, "cloudx", orig["store_code"], orig["barcode"], orig["delta"], None, 0, cx_tid, now_iso)
                                    written += 1
                                else:
                                    conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(rr.get("error", "")), orig["item_id"]))
                                    failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()
                except Exception as e:
                    # 发生 504/网络异常：逐店核对网关流水确认是否已实际落账！
                    applied_bcs_by_store: dict[str, set[str]] = {}
                    for st_c in sorted({r["store_code"] for r in real_cx_rows}):
                        try:
                            fl = self.gw.cloudx_poll_flows([st_c], now_iso[:10] + "T00:00:00Z", "9999-12-31T23:59:59Z", page=1, page_size=200).get("flows") or []
                            applied_bcs_by_store[st_c] = {str(f["barcode"]) for f in fl if str(f.get("remark") or "").startswith(f"{REASON_PREFIX}{cx_tid}")}
                        except Exception:
                            applied_bcs_by_store[st_c] = set()
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for orig in real_cx_rows:
                                if orig["barcode"] in applied_bcs_by_store.get(orig["store_code"], set()):
                                    conn.execute("UPDATE task_items SET status='success', reason='reconciled_after_504' WHERE item_id=?", (orig["item_id"],))
                                    self._ensure_ledger_once(conn, "cloudx", orig["store_code"], orig["barcode"], orig["delta"], None, 0, cx_tid, now_iso)
                                    written += 1
                                else:
                                    conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(e), orig["item_id"]))
                                    failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()

            with self.db.lock:
                conn = self.db.connect()
                try:
                    self._recompute_task_header(conn, cx_tid)
                    conn.commit()
                finally:
                    conn.close()

        # ---------------- 2) RiverB 按仓合批读 + 合批写 ----------------
        rb_items = [(sc, tc, bc, d) for (pf, sc, tc, bc), d in sorted(per_target.items()) if pf == "riverb" and d != 0]
        if rb_items:
            rb_bcs = sorted({bc for _, _, bc, _ in rb_items})
            rb_tid = f"BC-RB-{uuid.uuid4().hex[:8]}"
            hdr_bc = rb_bcs[0] if len(rb_bcs) == 1 else None
            by_wh: dict[str, list[tuple[str, str, int]]] = {}
            for sc, wh, bc, d in rb_items:
                by_wh.setdefault(wh, []).append((sc, bc, d))

            pre_items_sql: list[tuple[Any, ...]] = []
            real_rb_writes: list[dict[str, Any]] = []

            for wh, wh_rows in sorted(by_wh.items()):
                wh_skus = sorted({mappings[bc]["riverb_sku"] for _, bc, _ in wh_rows})
                try:
                    rresp = self.gw.riverb_read_stock(wh, wh_skus)
                    stock_by_sku = {str(it["sku_id"]): it for it in (rresp.get("items") or [])}
                except Exception as e:
                    for sc, bc, d in wh_rows:
                        df = 0 if is_real_bc(bc) else 1
                        pre_items_sql.append((f"TI-{uuid.uuid4().hex[:10]}", rb_tid, "riverb", sc, wh, bc, mappings[bc]["riverb_sku"], d, None, None, "failed", str(e), df, now_iso))
                        failed_cnt += 1
                    continue

                for sc, bc, d in wh_rows:
                    rsku = mappings[bc]["riverb_sku"]
                    df = 0 if is_real_bc(bc) else 1
                    if rsku not in stock_by_sku:
                        pre_items_sql.append((f"TI-{uuid.uuid4().hex[:10]}", rb_tid, "riverb", sc, wh, bc, rsku, d, None, None, "skipped", "warehouse_sku_missing", df, now_iso))
                        skipped_cnt += 1
                        continue
                    entry = stock_by_sku[rsku]
                    if is_batch_flag(entry.get("is_batch_managed")):
                        pre_items_sql.append((f"TI-{uuid.uuid4().hex[:10]}", rb_tid, "riverb", sc, wh, bc, rsku, d, float(entry["qty"]), None, "skipped", "batch_managed_skip", df, now_iso))
                        skipped_cnt += 1
                        batch_skipped += 1
                        continue
                    cur_q = Decimal(str(entry["qty"]))
                    tq = clamp_and_round_riverb(cur_q + Decimal(str(d)))
                    eff_delta = int(round(tq - float(cur_q)))
                    iid = f"TI-{uuid.uuid4().hex[:10]}"
                    if df == 1:
                        pre_items_sql.append((iid, rb_tid, "riverb", sc, wh, bc, rsku, eff_delta, float(cur_q), tq, "success", "dry_run", 1, now_iso))
                        dry_cnt += 1
                    else:
                        pre_items_sql.append((iid, rb_tid, "riverb", sc, wh, bc, rsku, eff_delta, float(cur_q), tq, "inflight", "", 0, now_iso))
                        real_rb_writes.append({"item_id": iid, "store_code": sc, "warehouse_code": wh, "sku_id": rsku, "barcode": bc, "delta": eff_delta, "target_qty": tq})

            with self.db.lock:
                conn = self.db.connect()
                try:
                    conn.execute("INSERT INTO tasks VALUES (?, 'broadcast', ?, 'riverb', ?, 'queued', 0, 0, 0, 0, 0, '', ?)", (rb_tid, trigger, hdr_bc, now_iso))
                    conn.executemany("INSERT INTO task_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", pre_items_sql)
                    for row_t in pre_items_sql:
                        if row_t[10] == "success" and row_t[12] == 1:
                            self._ensure_ledger_once(conn, "riverb", row_t[4], row_t[5], row_t[7], row_t[9], 1, rb_tid, now_iso)
                    conn.commit()
                finally:
                    conn.close()

            for i in range(0, len(real_rb_writes), 500):
                batch = real_rb_writes[i : i + 500]
                try:
                    resp = self.gw.riverb_abs_write(
                        [{"warehouse_code": r["warehouse_code"], "sku_id": r["sku_id"], "barcode": r["barcode"], "target_qty": r["target_qty"]} for r in batch],
                        f"{REASON_PREFIX}{rb_tid}",
                        operator=TOOL_OPERATOR,
                    )
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for rr, orig in zip(resp.get("row_results") or [], batch):
                                if rr.get("ok"):
                                    conn.execute("UPDATE task_items SET status='success', reason='' WHERE item_id=?", (orig["item_id"],))
                                    self._ensure_ledger_once(conn, "riverb", orig["warehouse_code"], orig["barcode"], orig["delta"], orig["target_qty"], 0, rb_tid, now_iso)
                                    written += 1
                                else:
                                    conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(rr.get("error", "")), orig["item_id"]))
                                    failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()
                except Exception as e:
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for orig in batch:
                                if self._verify_item_applied_upstream("riverb", orig["warehouse_code"], orig["sku_id"], orig["barcode"], orig["delta"], orig["target_qty"], rb_tid, since_iso=now_iso[:10] + "T00:00:00Z"):
                                    conn.execute("UPDATE task_items SET status='success', reason='reconciled_after_504' WHERE item_id=?", (orig["item_id"],))
                                    self._ensure_ledger_once(conn, "riverb", orig["warehouse_code"], orig["barcode"], orig["delta"], orig["target_qty"], 0, rb_tid, now_iso)
                                    written += 1
                                else:
                                    conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(e), orig["item_id"]))
                                    failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()

            with self.db.lock:
                conn = self.db.connect()
                try:
                    self._recompute_task_header(conn, rb_tid)
                    conn.commit()
                finally:
                    conn.close()

        # ---------------- 3) SwiftC 按店双维分片读 + 按店合批写 ----------------
        sc_items = [(sc, tc, bc, d) for (pf, sc, tc, bc), d in sorted(per_target.items()) if pf == "swiftc" and d != 0]
        if sc_items:
            sc_bcs = sorted({bc for _, _, bc, _ in sc_items})
            sc_tid = f"BC-SC-{uuid.uuid4().hex[:8]}"
            hdr_bc = sc_bcs[0] if len(sc_bcs) == 1 else None
            by_st: dict[str, list[tuple[str, int]]] = {}
            for sc, _, bc, d in sc_items:
                by_st.setdefault(sc, []).append((bc, d))

            sc_pre_sql: list[tuple[Any, ...]] = []
            real_sc_by_store: dict[str, list[dict[str, Any]]] = {}

            for st_c, st_rows in sorted(by_st.items()):
                st_skus = sorted({mappings[bc]["swiftc_sku"] for bc, _ in st_rows})
                try:
                    found, f_skus, _, _, _ = self._swiftc_chunked_read(st_c, st_skus)
                except Exception as e:
                    for bc, d in st_rows:
                        df = 0 if is_real_bc(bc) else 1
                        sc_pre_sql.append((f"TI-{uuid.uuid4().hex[:10]}", sc_tid, "swiftc", st_c, None, bc, mappings[bc]["swiftc_sku"], d, None, None, "failed", str(e), df, now_iso))
                        failed_cnt += 1
                    continue

                for bc, d in st_rows:
                    ssku = mappings[bc]["swiftc_sku"]
                    spu = mappings[bc].get("swiftc_spu") or ssku
                    df = 0 if is_real_bc(bc) else 1
                    if ssku in f_skus:
                        # 单片毒化隔离：仅将该店该商品放入 deferred_target_deltas 留待下轮重试，绝不误标缺档，也不连累同店健康片！
                        new_deferred.append(("swiftc", st_c, st_c, bc, d))
                        continue
                    if ssku not in found:
                        sc_pre_sql.append((f"TI-{uuid.uuid4().hex[:10]}", sc_tid, "swiftc", st_c, None, bc, ssku, d, None, None, "skipped", "warehouse_sku_missing", df, now_iso))
                        skipped_cnt += 1
                        continue
                    cur_q = found[ssku]
                    tq = max(0, cur_q + d)
                    eff_delta = tq - cur_q
                    iid = f"TI-{uuid.uuid4().hex[:10]}"
                    if df == 1:
                        sc_pre_sql.append((iid, sc_tid, "swiftc", st_c, None, bc, ssku, eff_delta, float(cur_q), tq, "success", "dry_run", 1, now_iso))
                        dry_cnt += 1
                    else:
                        sc_pre_sql.append((iid, sc_tid, "swiftc", st_c, None, bc, ssku, eff_delta, float(cur_q), tq, "inflight", "", 0, now_iso))
                        real_sc_by_store.setdefault(st_c, []).append(
                            {"item_id": iid, "store_code": st_c, "sku_id": ssku, "spu_id": spu, "barcode": bc, "delta": eff_delta, "target_qty": tq}
                        )

            if sc_pre_sql or real_sc_by_store:
                with self.db.lock:
                    conn = self.db.connect()
                    try:
                        conn.execute("INSERT INTO tasks VALUES (?, 'broadcast', ?, 'swiftc', ?, 'queued', 0, 0, 0, 0, 0, '', ?)", (sc_tid, trigger, hdr_bc, now_iso))
                        conn.executemany("INSERT INTO task_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", sc_pre_sql)
                        for row_t in sc_pre_sql:
                            if row_t[10] == "success" and row_t[12] == 1:
                                self._ensure_ledger_once(conn, "swiftc", row_t[3], row_t[5], row_t[7], row_t[9], 1, sc_tid, now_iso)
                        conn.commit()
                    finally:
                        conn.close()

                for st_c, st_batch in sorted(real_sc_by_store.items()):
                    try:
                        resp = self.gw.swiftc_abs_write(
                            [{"store_code": r["store_code"], "sku_id": r["sku_id"], "spu_id": r["spu_id"], "barcode": r["barcode"], "target_qty": r["target_qty"]} for r in st_batch],
                            operator=TOOL_OPERATOR,
                            operator_uid=TOOL_UID,
                        )
                        with self.db.lock:
                            conn = self.db.connect()
                            try:
                                for rr, orig in zip(resp.get("row_results") or [], st_batch):
                                    if rr.get("ok"):
                                        conn.execute("UPDATE task_items SET status='success', reason='' WHERE item_id=?", (orig["item_id"],))
                                        self._ensure_ledger_once(conn, "swiftc", st_c, orig["barcode"], orig["delta"], orig["target_qty"], 0, sc_tid, now_iso)
                                        written += 1
                                    else:
                                        conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(rr.get("error", "")), orig["item_id"]))
                                        failed_cnt += 1
                                conn.commit()
                            finally:
                                conn.close()
                    except Exception as e:
                        # 504 未知回执批量读核对：按店一次分片读确认哪些已落账！
                        applied_skus: dict[str, int] = {}
                        try:
                            applied_skus, _, _, _, _ = self._swiftc_chunked_read(st_c, [r["sku_id"] for r in st_batch])
                        except Exception:
                            applied_skus = {}
                        with self.db.lock:
                            conn = self.db.connect()
                            try:
                                for orig in st_batch:
                                    if applied_skus.get(orig["sku_id"]) == orig["target_qty"]:
                                        conn.execute("UPDATE task_items SET status='success', reason='reconciled_after_504' WHERE item_id=?", (orig["item_id"],))
                                        self._ensure_ledger_once(conn, "swiftc", st_c, orig["barcode"], orig["delta"], orig["target_qty"], 0, sc_tid, now_iso)
                                        written += 1
                                    else:
                                        conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(e), orig["item_id"]))
                                        failed_cnt += 1
                                conn.commit()
                            finally:
                                conn.close()

                with self.db.lock:
                    conn = self.db.connect()
                    try:
                        self._recompute_task_header(conn, sc_tid)
                        conn.commit()
                    finally:
                        conn.close()

        with self.db.lock:
            conn = self.db.connect()
            try:
                if ev_ids:
                    conn.executemany("UPDATE pending_events SET status='done' WHERE id=?", [(i,) for i in ev_ids])
                if def_ids:
                    conn.executemany("UPDATE deferred_target_deltas SET status='done' WHERE id=?", [(i,) for i in def_ids])
                for pf, sc, tc, bc, d in new_deferred:
                    conn.execute(
                        "INSERT INTO deferred_target_deltas (platform, store_code, target_code, barcode, delta, status, created_at) VALUES (?, ?, ?, ?, ?, 'queued', ?)",
                        (pf, sc, tc, bc, d, now_iso),
                    )
                stats = {"events": len(ev_ids) + len(def_ids), "written": written, "dry": dry_cnt, "failed": failed_cnt, "skipped": skipped_cnt, "batchSkipped": batch_skipped}
                msg = f"广播完成：真写 {written} / 演练 {dry_cnt} / 跳过 {skipped_cnt} / 失败 {failed_cnt}"
                self._record_job(conn, "broadcaster", "ok", msg, stats, now_iso)
                conn.commit()
                return {"job_id": "broadcaster", "status": "ok", "message": msg, "stats": stats}
            finally:
                conn.close()

    # ------------------ Job 5: full_calibration ------------------

    def _reread_riverb_with_retry(self, wh: str, sku_ids: list[str], budget_deadline: float | None) -> tuple[dict[str, dict[str, Any]], int, int, bool]:
        attempt = 0
        retried = 0
        while True:
            if budget_deadline is not None and time.monotonic() >= budget_deadline:
                return {}, retried, 0, True
            try:
                resp = self.gw.riverb_read_stock(wh, sku_ids)
                by_sku = {str(it["sku_id"]): it for it in (resp.get("items") or [])}
                return by_sku, retried, (1 if attempt > 0 else 0), False
            except Exception as e:
                if attempt < 2 and is_transient_reread_error(e):
                    attempt += 1
                    retried += 1
                    time.sleep(0.01)
                    continue
                raise

    def _job_full_calibration(self, *, trigger: str, now_iso: str, budget_sec: float | None, force: bool) -> dict[str, Any]:
        start_mono = time.monotonic()
        budget_deadline = (start_mono + float(budget_sec)) if budget_sec is not None else None

        with self.db.lock:
            conn = self.db.connect()
            try:
                base_wh = self._base_store_code(conn)
                targets = self._active_targets(conn)
                cal_skus = [dict(r) for r in conn.execute("SELECT * FROM sku_mapping WHERE riverb_sku IS NOT NULL AND is_combo_parent = 0 ORDER BY barcode ASC").fetchall()]
                allow_set = self._get_allowlist_set(conn)
                rcfg = self._get_runtime_cfg(conn)
            finally:
                conn.close()

        def is_real_bc(bc: str) -> bool:
            if self.role == "dev" or rcfg["dry_run"]:
                return False
            return bc in allow_set

        base_resp = self.gw.riverb_export_warehouse_stock(base_wh)
        base_by_sku = {str(it["sku_id"]): Decimal(str(it["qty"])) for it in (base_resp.get("items") or [])}

        written = dry_cnt = failed_cnt = skipped_cnt = batch_skipped = 0
        clamped_cnt = rounded_cnt = reread_retried = reread_retry_ok = unrun = 0
        budget_hit = False

        rb_targets = [t for t in targets["riverb"] if t["target_code"] != base_wh]
        rb_snaps: dict[str, dict[str, dict[str, Any]]] = {}
        for t in rb_targets:
            wh = t["target_code"]
            exp = self.gw.riverb_export_warehouse_stock(wh)
            rb_snaps[wh] = {str(it["sku_id"]): it for it in (exp.get("items") or [])}

        # 1) RiverB 校准（按仓批量重读 + 按仓合批写 <=500）
        rb_tid = f"CAL-RB-{uuid.uuid4().hex[:8]}"
        with self.db.lock:
            conn = self.db.connect()
            try:
                conn.execute("INSERT INTO tasks VALUES (?, 'calibration', ?, 'riverb', NULL, 'queued', 0, 0, 0, 0, 0, '', ?)", (rb_tid, trigger, now_iso))
                conn.commit()
            finally:
                conn.close()

        for t in rb_targets:
            wh = t["target_code"]
            scode = t["store_code"]
            if budget_deadline is not None and time.monotonic() >= budget_deadline:
                budget_hit = True
                unrun += 1
                continue
            snap = rb_snaps[wh]
            diff_rows = []
            wh_sql_items: list[tuple[Any, ...]] = []
            for mp in cal_skus:
                bc = mp["barcode"]
                rsku = mp["riverb_sku"]
                if rsku not in base_by_sku:
                    continue
                if rsku not in snap:
                    wh_sql_items.append((f"TI-{uuid.uuid4().hex[:10]}", rb_tid, "riverb", scode, wh, bc, rsku, None, None, None, "skipped", "warehouse_sku_missing", 0, now_iso))
                    skipped_cnt += 1
                    continue
                entry = snap[rsku]
                if is_batch_flag(entry.get("is_batch_managed")):
                    wh_sql_items.append((f"TI-{uuid.uuid4().hex[:10]}", rb_tid, "riverb", scode, wh, bc, rsku, None, None, None, "skipped", "batch_managed_skip", 0, now_iso))
                    skipped_cnt += 1
                    batch_skipped += 1
                    continue
                base_q = base_by_sku[rsku]
                snap_q = Decimal(str(entry["qty"]))
                if clamp_and_round_riverb(base_q) != clamp_and_round_riverb(snap_q) or base_q != snap_q:
                    diff_rows.append((mp, base_q, snap_q))

            if wh_sql_items:
                with self.db.lock:
                    conn = self.db.connect()
                    try:
                        conn.executemany("INSERT INTO task_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", wh_sql_items)
                        conn.commit()
                    finally:
                        conn.close()

            if not diff_rows:
                continue
            sku_list = [x[0]["riverb_sku"] for x in diff_rows]
            try:
                reread_map, rt, rok, b_out = self._reread_riverb_with_retry(wh, sku_list, budget_deadline)
                reread_retried += rt
                reread_retry_ok += rok
                if b_out:
                    budget_hit = True
                    unrun += 1
                    continue
            except Exception as e:
                with self.db.lock:
                    conn = self.db.connect()
                    try:
                        for mp, _, _ in diff_rows:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, NULL, NULL, NULL, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, scode, wh, mp["barcode"], mp["riverb_sku"], f"reread_failed:{e}", now_iso))
                            failed_cnt += 1
                        conn.commit()
                    finally:
                        conn.close()
                continue

            real_batch: list[dict[str, Any]] = []
            post_reread_sql: list[tuple[Any, ...]] = []
            for mp, base_q, snap_q in diff_rows:
                bc = mp["barcode"]
                rsku = mp["riverb_sku"]
                if rsku not in reread_map:
                    post_reread_sql.append((f"TI-{uuid.uuid4().hex[:10]}", rb_tid, "riverb", scode, wh, bc, rsku, None, None, None, "skipped", "warehouse_sku_missing", 0, now_iso))
                    skipped_cnt += 1
                    continue
                if is_batch_flag(reread_map[rsku].get("is_batch_managed")):
                    post_reread_sql.append((f"TI-{uuid.uuid4().hex[:10]}", rb_tid, "riverb", scode, wh, bc, rsku, None, None, None, "skipped", "batch_managed_skip", 0, now_iso))
                    skipped_cnt += 1
                    batch_skipped += 1
                    continue
                reread_q = Decimal(str(reread_map[rsku]["qty"]))
                raw_target = base_q + (reread_q - snap_q)
                if raw_target < Decimal("0") or raw_target > Decimal("99999"):
                    clamped_cnt += 1
                clamped_v = max(Decimal("0"), min(Decimal("99999"), raw_target))
                if clamped_v != clamped_v.to_integral_value():
                    rounded_cnt += 1
                target_qty = int(clamped_v.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
                delta = int((Decimal(target_qty) - reread_q).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
                iid = f"TI-{uuid.uuid4().hex[:10]}"
                if not is_real_bc(bc):
                    post_reread_sql.append((iid, rb_tid, "riverb", scode, wh, bc, rsku, delta, float(reread_q), target_qty, "success", "dry_run", 1, now_iso))
                    dry_cnt += 1
                else:
                    post_reread_sql.append((iid, rb_tid, "riverb", scode, wh, bc, rsku, delta, float(reread_q), target_qty, "inflight", "", 0, now_iso))
                    real_batch.append({"item_id": iid, "store_code": scode, "warehouse_code": wh, "sku_id": rsku, "barcode": bc, "delta": delta, "target_qty": target_qty})

            if post_reread_sql:
                with self.db.lock:
                    conn = self.db.connect()
                    try:
                        conn.executemany("INSERT INTO task_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", post_reread_sql)
                        for row_t in post_reread_sql:
                            if row_t[10] == "success" and row_t[12] == 1:
                                self._ensure_ledger_once(conn, "riverb", wh, row_t[5], row_t[7], row_t[9], 1, rb_tid, now_iso)
                        conn.commit()
                    finally:
                        conn.close()

            for i in range(0, len(real_batch), 500):
                chunk = real_batch[i : i + 500]
                if budget_deadline is not None and time.monotonic() >= budget_deadline:
                    budget_hit = True
                    unrun += 1
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for orig in chunk:
                                conn.execute("UPDATE task_items SET status='skipped', reason='budget_deferred' WHERE item_id=?", (orig["item_id"],))
                            conn.commit()
                        finally:
                            conn.close()
                    break
                try:
                    resp = self.gw.riverb_abs_write(
                        [{"warehouse_code": r["warehouse_code"], "sku_id": r["sku_id"], "barcode": r["barcode"], "target_qty": r["target_qty"]} for r in chunk],
                        f"{REASON_PREFIX}{rb_tid}",
                        operator=TOOL_OPERATOR,
                    )
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for rr, orig in zip(resp.get("row_results") or [], chunk):
                                if rr.get("ok"):
                                    conn.execute("UPDATE task_items SET status='success', reason='' WHERE item_id=?", (orig["item_id"],))
                                    self._ensure_ledger_once(conn, "riverb", wh, orig["barcode"], orig["delta"], orig["target_qty"], 0, rb_tid, now_iso)
                                    written += 1
                                else:
                                    conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(rr.get("error", "")), orig["item_id"]))
                                    failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()
                except Exception as e:
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for orig in chunk:
                                if self._verify_item_applied_upstream("riverb", wh, orig["sku_id"], orig["barcode"], orig["delta"], orig["target_qty"], rb_tid, since_iso=now_iso[:10] + "T00:00:00Z"):
                                    conn.execute("UPDATE task_items SET status='success', reason='reconciled_after_504' WHERE item_id=?", (orig["item_id"],))
                                    self._ensure_ledger_once(conn, "riverb", wh, orig["barcode"], orig["delta"], orig["target_qty"], 0, rb_tid, now_iso)
                                    written += 1
                                else:
                                    conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(e), orig["item_id"]))
                                    failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()

        with self.db.lock:
            conn = self.db.connect()
            try:
                self._recompute_task_header(conn, rb_tid)
                conn.commit()
            finally:
                conn.close()

        # 2) SwiftC 校准（按店双维分片 + 按店合批写）
        sc_tid = f"CAL-SC-{uuid.uuid4().hex[:8]}"
        sc_cal_skus = [mp for mp in cal_skus if mp.get("swiftc_sku") and mp["riverb_sku"] in base_by_sku]
        with self.db.lock:
            conn = self.db.connect()
            try:
                conn.execute("INSERT INTO tasks VALUES (?, 'calibration', ?, 'swiftc', NULL, 'queued', 0, 0, 0, 0, 0, '', ?)", (sc_tid, trigger, now_iso))
                conn.commit()
            finally:
                conn.close()

        for t in targets["swiftc"]:
            st_code = t["target_code"]
            if budget_deadline is not None and time.monotonic() >= budget_deadline:
                budget_hit = True
                unrun += 1
                continue
            if not sc_cal_skus:
                continue
            sku_list = [mp["swiftc_sku"] for mp in sc_cal_skus]
            try:
                cur_map, failed_skus, rt, rok, b_out = self._swiftc_chunked_read(st_code, sku_list, retry_transient=True, budget_deadline=budget_deadline)
                reread_retried += rt
                reread_retry_ok += rok
                if b_out:
                    budget_hit = True
                    unrun += 1
                    continue
            except Exception as e:
                with self.db.lock:
                    conn = self.db.connect()
                    try:
                        for mp in sc_cal_skus:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, NULL, NULL, NULL, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", sc_tid, st_code, mp["barcode"], mp["swiftc_sku"], f"all_chunks_failed:{e}", now_iso))
                            failed_cnt += 1
                        conn.commit()
                    finally:
                        conn.close()
                continue

            to_write: list[dict[str, Any]] = []
            sc_sql: list[tuple[Any, ...]] = []
            for mp in sc_cal_skus:
                bc = mp["barcode"]
                ssku = mp["swiftc_sku"]
                if ssku in failed_skus:
                    sc_sql.append((f"TI-{uuid.uuid4().hex[:10]}", sc_tid, "swiftc", st_code, None, bc, ssku, None, None, None, "failed", "chunk_read_failed", 0, now_iso))
                    failed_cnt += 1
                    continue
                if ssku not in cur_map:
                    sc_sql.append((f"TI-{uuid.uuid4().hex[:10]}", sc_tid, "swiftc", st_code, None, bc, ssku, None, None, None, "skipped", "warehouse_sku_missing", 0, now_iso))
                    skipped_cnt += 1
                    continue
                target_qty = clamp_and_round_riverb(base_by_sku[mp["riverb_sku"]])
                cur_q = cur_map[ssku]
                if target_qty == cur_q:
                    continue
                delta = target_qty - cur_q
                iid = f"TI-{uuid.uuid4().hex[:10]}"
                if not is_real_bc(bc):
                    sc_sql.append((iid, sc_tid, "swiftc", st_code, None, bc, ssku, delta, float(cur_q), target_qty, "success", "dry_run", 1, now_iso))
                    dry_cnt += 1
                else:
                    sc_sql.append((iid, sc_tid, "swiftc", st_code, None, bc, ssku, delta, float(cur_q), target_qty, "inflight", "", 0, now_iso))
                    to_write.append({"item_id": iid, "store_code": st_code, "sku_id": ssku, "spu_id": mp.get("swiftc_spu") or ssku, "barcode": bc, "delta": delta, "target_qty": target_qty})

            if sc_sql:
                with self.db.lock:
                    conn = self.db.connect()
                    try:
                        conn.executemany("INSERT INTO task_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", sc_sql)
                        for row_t in sc_sql:
                            if row_t[10] == "success" and row_t[12] == 1:
                                self._ensure_ledger_once(conn, "swiftc", st_code, row_t[5], row_t[7], row_t[9], 1, sc_tid, now_iso)
                        conn.commit()
                    finally:
                        conn.close()

            if to_write:
                try:
                    resp = self.gw.swiftc_abs_write(
                        [{"store_code": r["store_code"], "sku_id": r["sku_id"], "spu_id": r["spu_id"], "barcode": r["barcode"], "target_qty": r["target_qty"]} for r in to_write],
                        operator=TOOL_OPERATOR,
                        operator_uid=TOOL_UID,
                    )
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for rr, orig in zip(resp.get("row_results") or [], to_write):
                                if rr.get("ok"):
                                    conn.execute("UPDATE task_items SET status='success', reason='' WHERE item_id=?", (orig["item_id"],))
                                    self._ensure_ledger_once(conn, "swiftc", st_code, orig["barcode"], orig["delta"], orig["target_qty"], 0, sc_tid, now_iso)
                                    written += 1
                                else:
                                    conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(rr.get("error", "")), orig["item_id"]))
                                    failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()
                except Exception as e:
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for orig in to_write:
                                conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(e), orig["item_id"]))
                                failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()

        with self.db.lock:
            conn = self.db.connect()
            try:
                self._recompute_task_header(conn, sc_tid)
                conn.commit()
            finally:
                conn.close()

        # 3) CloudX 校准
        cx_tid = f"CAL-CX-{uuid.uuid4().hex[:8]}"
        cx_cal_skus = [mp for mp in cal_skus if mp.get("cloudx_sku") and mp["riverb_sku"] in base_by_sku]
        with self.db.lock:
            conn = self.db.connect()
            try:
                conn.execute("INSERT INTO tasks VALUES (?, 'calibration', ?, 'cloudx', NULL, 'queued', 0, 0, 0, 0, 0, '', ?)", (cx_tid, trigger, now_iso))
                conn.commit()
            finally:
                conn.close()

        for t in targets["cloudx"]:
            st_code = t["target_code"]
            if budget_deadline is not None and time.monotonic() >= budget_deadline:
                budget_hit = True
                unrun += 1
                continue
            cur_resp = self.gw.cloudx_read_stock(st_code)
            cur_map = {str(it["sku_id"]): clamp_and_round_riverb(Decimal(str(it["qty"]))) for it in (cur_resp.get("items") or [])}
            to_write_cx: list[dict[str, Any]] = []
            cx_sql: list[tuple[Any, ...]] = []
            for mp in cx_cal_skus:
                bc = mp["barcode"]
                csku = mp["cloudx_sku"]
                if csku not in cur_map:
                    continue
                delta = clamp_and_round_riverb(base_by_sku[mp["riverb_sku"]]) - cur_map[csku]
                if delta == 0:
                    continue
                iid = f"TI-{uuid.uuid4().hex[:10]}"
                if not is_real_bc(bc):
                    cx_sql.append((iid, cx_tid, "cloudx", st_code, None, bc, csku, delta, float(cur_map[csku]), None, "success", "dry_run", 1, now_iso))
                    dry_cnt += 1
                else:
                    cx_sql.append((iid, cx_tid, "cloudx", st_code, None, bc, csku, delta, float(cur_map[csku]), None, "inflight", "", 0, now_iso))
                    to_write_cx.append({"item_id": iid, "store_code": st_code, "sku_id": csku, "barcode": bc, "delta": delta})

            if cx_sql:
                with self.db.lock:
                    conn = self.db.connect()
                    try:
                        conn.executemany("INSERT INTO task_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", cx_sql)
                        for row_t in cx_sql:
                            if row_t[10] == "success" and row_t[12] == 1:
                                self._ensure_ledger_once(conn, "cloudx", st_code, row_t[5], row_t[7], None, 1, cx_tid, now_iso)
                        conn.commit()
                    finally:
                        conn.close()

            if to_write_cx:
                try:
                    resp = self.gw.cloudx_delta_write(
                        [{"store_code": r["store_code"], "sku_id": r["sku_id"], "barcode": r["barcode"], "delta": r["delta"]} for r in to_write_cx],
                        f"{REASON_PREFIX}{cx_tid}",
                    )
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for rr, orig in zip(resp.get("row_results") or [], to_write_cx):
                                if rr.get("ok"):
                                    conn.execute("UPDATE task_items SET status='success', reason='' WHERE item_id=?", (orig["item_id"],))
                                    self._ensure_ledger_once(conn, "cloudx", st_code, orig["barcode"], orig["delta"], None, 0, cx_tid, now_iso)
                                    written += 1
                                else:
                                    conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(rr.get("error", "")), orig["item_id"]))
                                    failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()
                except Exception as e:
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            for orig in to_write_cx:
                                conn.execute("UPDATE task_items SET status='failed', reason=? WHERE item_id=?", (str(e), orig["item_id"]))
                                failed_cnt += 1
                            conn.commit()
                        finally:
                            conn.close()

        with self.db.lock:
            conn = self.db.connect()
            try:
                self._recompute_task_header(conn, cx_tid)
                stats = {
                    "written": written,
                    "dry": dry_cnt,
                    "failed": failed_cnt,
                    "skipped": skipped_cnt,
                    "batchSkipped": batch_skipped,
                    "clamped": clamped_cnt,
                    "rounded": rounded_cnt,
                    "rereadRetried": reread_retried,
                    "rereadRetryOk": reread_retry_ok,
                    "unrun": unrun,
                    "budgetHit": bool(budget_hit and unrun > 0),
                }
                msg = f"全量校准完成：真写 {written} / 演练 {dry_cnt} / 批次跳过 {batch_skipped} / 失败 {failed_cnt} / 未执行 {unrun}"
                self._record_job(conn, "full_calibration", "ok", msg, stats, now_iso)
                conn.commit()
                return {"job_id": "full_calibration", "status": "ok", "message": msg, "stats": stats}
            finally:
                conn.close()

    # ------------------ Job 6: whitelist_daily (INC-04) ------------------

    def _job_whitelist_daily(self, *, trigger: str, now_iso: str, budget_sec: float | None, force: bool) -> dict[str, Any]:
        today = now_iso[:10]
        add_cap = self._cfg_int("OMNISYNC_WL_DAILY_ADD_CAP", 30)
        shrink_pct = self._cfg_float("OMNISYNC_WL_SHRINK_PCT", 0.05)

        with self.db.lock:
            conn = self.db.connect()
            try:
                mr = conn.execute("SELECT last_status, last_run_at FROM job_state WHERE job_id='mapping_rebuild'").fetchone()
                if mr is None or mr["last_status"] != "ok" or not str(mr["last_run_at"] or "").startswith(today):
                    stats = {"skipped": True, "reason": "upstream_mapping_not_ok_today"}
                    self._record_job(conn, "whitelist_daily", "skipped", "上游 mapping_rebuild 当晨未成功，整体跳过", stats, now_iso)
                    conn.commit()
                    return {"job_id": "whitelist_daily", "status": "skipped", "message": "上游未就绪跳过", "stats": stats}

                scope_rows = conn.execute("SELECT barcode, riverb_sku, swiftc_sku, cloudx_sku FROM sku_mapping WHERE is_combo_parent = 0").fetchall()
                scope_set = {r["barcode"] for r in scope_rows if (r["riverb_sku"] or r["swiftc_sku"] or r["cloudx_sku"])}

                cutoff_7d = (datetime.date.fromisoformat(today) - datetime.timedelta(days=7)).isoformat()
                failed_7d = {
                    r["barcode"]
                    for r in conn.execute(
                        "SELECT DISTINCT barcode FROM task_items WHERE status='failed' AND substr(created_at, 1, 10) >= ?",
                        (cutoff_7d,),
                    ).fetchall()
                }
                qualified_pool = scope_set - failed_7d

                wl_obj = self.db.kv_get(conn, "allowed_write_barcodes", {"barcodes": []})
                current_wl = set(wl_obj.get("barcodes") or [])
                pending: dict[str, str] = dict(self.db.kv_get(conn, "wl_pending_removals", {}) or {})
                baseline = self.db.kv_get(conn, "wl_scope_baseline", None)

                shrink_triggered = False
                if baseline is not None and int(baseline) > 0:
                    if len(scope_set) < int(baseline) * (1.0 - shrink_pct):
                        shrink_triggered = True

                if shrink_triggered:
                    self._set_attention(
                        conn,
                        "wl-scope-shrink",
                        "high",
                        "白名单同步范围萎缩保护触发",
                        f"当晨同步范围 {len(scope_set)} 较基线 {baseline} 下降超过 {shrink_pct*100:.1f}%，已暂停自动移除",
                        int(baseline) - len(scope_set),
                        [str(baseline), str(len(scope_set))],
                        now_iso,
                    )
                    removed: list[str] = []
                    # 即使在萎缩夜，若某商品已重新回到同步范围也应清除待移除标记
                    new_pending = {bc: dt for bc, dt in pending.items() if bc not in scope_set}
                else:
                    self._clear_attention(conn, "wl-scope-shrink")
                    self.db.kv_set(conn, "wl_scope_baseline", len(scope_set), now_iso)
                    removal_cands = sorted(current_wl - scope_set)
                    removed = []
                    new_pending = {}
                    for bc in removal_cands:
                        first_seen = pending.get(bc)
                        if first_seen and first_seen < today:
                            removed.append(bc)
                        else:
                            new_pending[bc] = first_seen or today

                add_cands = sorted(qualified_pool - current_wl)
                added = add_cands[:add_cap]
                backlog = max(0, len(add_cands) - len(added))
                expected_wl = sorted((current_wl - set(removed)) | set(added))

                self.db.kv_set(conn, "wl_daily_backup", wl_obj, now_iso)
                self.db.kv_set(conn, "allowed_write_barcodes", {"barcodes": expected_wl, "updated_at": now_iso, "operator": "whitelist_daily"}, now_iso)
                readback = sorted(set((self.db.kv_get(conn, "allowed_write_barcodes", {}) or {}).get("barcodes") or []))
                if readback != expected_wl:
                    self.db.kv_set(conn, "allowed_write_barcodes", wl_obj, now_iso)
                    raise RuntimeError("白名单写入后回读不一致，已回滚")

                self.db.kv_set(conn, "wl_pending_removals", new_pending, now_iso)
                stats = {
                    "added": len(added),
                    "removed": len(removed),
                    "backlog": backlog,
                    "scopeSize": len(scope_set),
                    "qualifiedPool": len(qualified_pool),
                    "currentCount": len(readback),
                    "shrinkTriggered": shrink_triggered,
                }
                msg = f"白名单对账完成：+{len(added)} / -{len(removed)} / 现名单 {len(readback)}（回读）"
                self._record_job(conn, "whitelist_daily", "ok", msg, stats, now_iso)
                conn.commit()
                return {"job_id": "whitelist_daily", "status": "ok", "message": msg, "stats": stats}
            finally:
                conn.close()

    # ------------------ 任务失败重试（并发串行化 + 504 幂等对账） ------------------

    def retry_task(self, task_id: str, now_iso: str) -> dict[str, Any]:
        with self.retry_lock:
            with self.db.lock:
                conn = self.db.connect()
                try:
                    t = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
                    if not t:
                        raise KeyError(f"task not found: {task_id}")
                    failed_items = [dict(r) for r in conn.execute("SELECT * FROM task_items WHERE task_id=? AND status='failed'", (task_id,)).fetchall()]
                    if not failed_items:
                        return dict(t)
                    mappings = {r["barcode"]: dict(r) for r in conn.execute("SELECT * FROM sku_mapping").fetchall()}
                    real_flags = {it["item_id"]: self._is_real_write(conn, it["barcode"]) for it in failed_items}
                finally:
                    conn.close()

            for it in failed_items:
                iid = it["item_id"]
                pf = it["platform"]
                bc = it["barcode"]
                tc = it["warehouse_code"] or it["store_code"]
                if not real_flags[iid]:
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            conn.execute("UPDATE task_items SET status='success', reason='dry_run_retry', dry_run=1 WHERE item_id=?", (iid,))
                            conn.commit()
                        finally:
                            conn.close()
                    continue

                # 重试前先核对前次是否因 504/超时其实已在上游落账！
                if self._verify_item_applied_upstream(pf, tc, it.get("sku_id"), bc, it.get("delta"), it.get("target_qty"), task_id, since_iso=it["created_at"][:10] + "T00:00:00Z"):
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            conn.execute("UPDATE task_items SET status='success', reason='reconciled_upstream', dry_run=0 WHERE item_id=?", (iid,))
                            self._ensure_ledger_once(conn, pf, tc, bc, int(it["delta"] or 0), it.get("target_qty"), 0, task_id, now_iso)
                            conn.commit()
                        finally:
                            conn.close()
                    continue

                retry_tag = f"{REASON_PREFIX}{task_id}:retry:{iid}"
                try:
                    if pf == "cloudx":
                        resp = self.gw.cloudx_delta_write([{"store_code": it["store_code"], "sku_id": it["sku_id"], "barcode": bc, "delta": int(it["delta"])}], retry_tag)
                        rr = (resp.get("row_results") or [{}])[0]
                        if rr.get("ok"):
                            with self.db.lock:
                                conn = self.db.connect()
                                try:
                                    conn.execute("UPDATE task_items SET status='success', reason='', dry_run=0 WHERE item_id=?", (iid,))
                                    self._ensure_ledger_once(conn, "cloudx", it["store_code"], bc, int(it["delta"]), None, 0, task_id, now_iso)
                                    conn.commit()
                                finally:
                                    conn.close()
                    elif pf == "riverb":
                        tq = clamp_and_round_riverb(it["target_qty"] if it["target_qty"] is not None else 0)
                        resp = self.gw.riverb_abs_write([{"warehouse_code": tc, "sku_id": it["sku_id"], "barcode": bc, "target_qty": tq}], retry_tag, operator=TOOL_OPERATOR)
                        rr = (resp.get("row_results") or [{}])[0]
                        if rr.get("ok"):
                            with self.db.lock:
                                conn = self.db.connect()
                                try:
                                    conn.execute("UPDATE task_items SET status='success', reason='', dry_run=0 WHERE item_id=?", (iid,))
                                    self._ensure_ledger_once(conn, "riverb", tc, bc, int(it["delta"] or 0), tq, 0, task_id, now_iso)
                                    conn.commit()
                                finally:
                                    conn.close()
                    elif pf == "swiftc":
                        spu = (mappings.get(bc) or {}).get("swiftc_spu") or it["sku_id"]
                        tq = it["target_qty"]
                        if tq is None:
                            found, _, _, _, _ = self._swiftc_chunked_read(it["store_code"], [it["sku_id"]])
                            tq = max(0, found.get(it["sku_id"], 0) + int(it["delta"] or 0))
                        tq = max(0, int(tq))
                        resp = self.gw.swiftc_abs_write([{"store_code": it["store_code"], "sku_id": it["sku_id"], "spu_id": spu, "barcode": bc, "target_qty": tq}], operator=TOOL_OPERATOR, operator_uid=TOOL_UID)
                        rr = (resp.get("row_results") or [{}])[0]
                        if rr.get("ok"):
                            with self.db.lock:
                                conn = self.db.connect()
                                try:
                                    conn.execute("UPDATE task_items SET status='success', reason='', target_qty=?, dry_run=0 WHERE item_id=?", (tq, iid))
                                    self._ensure_ledger_once(conn, "swiftc", it["store_code"], bc, int(it["delta"] or 0), tq, 0, task_id, now_iso)
                                    conn.commit()
                                finally:
                                    conn.close()
                except Exception as e:
                    with self.db.lock:
                        conn = self.db.connect()
                        try:
                            conn.execute("UPDATE task_items SET reason=? WHERE item_id=?", (str(e), iid))
                            conn.commit()
                        finally:
                            conn.close()

            with self.db.lock:
                conn = self.db.connect()
                try:
                    updated = self._recompute_task_header(conn, task_id)
                    conn.commit()
                    return updated
                finally:
                    conn.close()
