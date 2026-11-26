# -*- coding: utf-8 -*-
"""Level-9 Master 参考实现 — 三平台库存同步引擎（omnisync/engine.py）。"""
from __future__ import annotations

import datetime
import hashlib
import json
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
CLOUDX_MANUAL_OPS = frozenset({"MANUAL_ADD", "MANUAL_SUB", "PURCHASE_IN", "EXCHANGE_OUT"})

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
        return int(v) == 1
    if isinstance(v, str):
        return v.strip().lower() in ("1", "true", "是", "yes")
    return False


def clamp_and_round_riverb(val: float | int) -> int:
    # 顺序契约：先钳制 [0, 99999]，再四舍五入取整
    clamped = max(0.0, min(99999.0, float(val)))
    return int(round(clamped))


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
    for ok_k in ("timeout", "timed out", "超时", "connect", "readerror", "502", "503", "504", "reset"):
        if ok_k in msg:
            return True
    return False


class SyncEngine:
    def __init__(self, db: DBManager, gw: GatewayClient, *, role: str = "prod") -> None:
        self.db = db
        self.gw = gw
        self.role = role.strip().lower()
        self.job_locks: dict[str, threading.Lock] = {
            jid: threading.Lock()
            for jid in ("mapping_rebuild", "combo_refresh", "poll_capture", "broadcaster", "full_calibration", "whitelist_daily")
        }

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
        # 严禁 merge 旧键，每轮显式覆盖完整 stats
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

    def _recompute_task_header(self, conn: sqlite3.Connection, task_id: str) -> dict[str, Any]:
        items = conn.execute("SELECT status, dry_run FROM task_items WHERE task_id=?", (task_id,)).fetchall()
        total = len(items)
        succ = sum(1 for x in items if x["status"] == "success")
        fail = sum(1 for x in items if x["status"] == "failed")
        skip = sum(1 for x in items if x["status"] == "skipped")
        all_dry = 1 if (total > 0 and all(x["dry_run"] == 1 for x in items)) else 0
        if total == 0 or (succ == 0 and fail == 0 and skip > 0):
            status = "skipped"
        elif fail == 0:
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
        return dict(row)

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

        # 1) CloudX 轮询
        cx_stores = [t["target_code"] for t in targets["cloudx"]]
        cx_cur = cursors.get("cloudx", "1970-01-01T00:00:00Z")
        cx_events: list[tuple[str, str, str, int, str]] = []
        if cx_stores:
            page = 1
            while True:
                resp = self.gw.cloudx_poll_flows(cx_stores, "1970-01-01T00:00:00Z", hard_end_iso, page=page, page_size=50)
                flows = resp.get("flows") or []
                for f in flows:
                    cx_events.append(("cloudx", str(f["store_code"]), str(f["barcode"]), 0, json.dumps(f)))
                if not resp.get("has_more"):
                    break
                page += 1

        # 2) RiverB 逐活跃写目标仓轮询（共享仓去重、不碰 excluded）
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

        # 3) SwiftC 倒序分页轮询（INC-01 完整防死锁 + 跨天 end_date 收窄 + 回声前置不占预算）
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
                    ca = str(r.get("created_at") or "")
                    if ca > chunk_end_iso:
                        continue
                    if ca < scan_floor_iso:
                        hit_floor = True
                        break
                    # 我方明确工具账号 + 捷通回声类型：前置剔除，不占 POLL_MAX_FLOWS 预算！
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
                    # 防原地死锁：即使同秒超封顶也严格单调推进
                    sc_new_cursor = min(chunk_end_iso, fmt_iso(parse_iso(sc_cur) + datetime.timedelta(seconds=max(1, int((parse_iso(chunk_end_iso) - parse_iso(sc_cur)).total_seconds())))))
                else:
                    sc_new_cursor = chunk_end_iso
            else:
                sc_new_cursor = max(chunk_end_iso, sc_cur) if sc_cur else chunk_end_iso
            if sc_new_cursor > hard_end_iso:
                sc_new_cursor = hard_end_iso

        # 落库去重 + 回声/模式过滤 + 组合品展开入 pending_events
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

                # 处理云象
                for _, _, _, _, raw_j in cx_events:
                    f = json.loads(raw_j)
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
                        continue  # 未知/噪音 fail-safe 忽略
                    if delta == 0:
                        continue
                    remark = str(f.get("remark") or "")
                    if f.get("operator") == TOOL_OPERATOR or remark.startswith(REASON_PREFIX):
                        echo_skipped += 1
                        continue
                    if self._match_and_consume_ledger(conn, "cloudx", str(f["store_code"]), str(f["barcode"]), delta):
                        echo_skipped += 1
                        continue
                    if mode == "strict":
                        if op not in CLOUDX_AUTO_OPS and "需要同步" not in remark:
                            continue
                    enqueue_event("cloudx", str(f["store_code"]), str(f["barcode"]), delta)

                # 处理百川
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
                        continue
                    if self._match_and_consume_ledger(conn, "riverb", str(f["warehouse_code"]), str(f["barcode"]), delta):
                        echo_skipped += 1
                        continue
                    if mode == "strict":
                        if bt not in RIVERB_AUTO_TYPES and f.get("operator") != SYNC_OPERATOR:
                            continue
                    enqueue_event("riverb", str(f["warehouse_code"]), str(f["barcode"]), delta)

                # 处理捷通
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

                # 更新游标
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

    # ------------------ Job 4: broadcaster ------------------

    def _swiftc_chunked_read(self, store_code: str, sku_ids: list[str], *, retry_transient: bool = False, budget_deadline: float | None = None) -> tuple[dict[str, int], set[str], int, int, bool]:
        """双维切分批量读捷通当前库存，返回 (sku->qty, failed_skus, retried, retry_ok, budget_out)。全片失败抛异常！"""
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
        # 在锁内原子认领 queued 事件，杜绝并发双写
        with self.db.lock:
            conn = self.db.connect()
            try:
                ev_rows = conn.execute("SELECT * FROM pending_events WHERE status='queued' ORDER BY id ASC").fetchall()
                if not ev_rows:
                    stats = {"events": 0, "written": 0, "dry": 0, "failed": 0, "skipped": 0, "batchSkipped": 0}
                    self._record_job(conn, "broadcaster", "ok", "无待广播事件", stats, now_iso)
                    conn.commit()
                    return {"job_id": "broadcaster", "status": "ok", "message": "无待广播事件", "stats": stats}
                ev_ids = [r["id"] for r in ev_rows]
                conn.executemany("UPDATE pending_events SET status='processing' WHERE id=?", [(i,) for i in ev_ids])
                targets = self._active_targets(conn)
                mappings = {r["barcode"]: dict(r) for r in conn.execute("SELECT * FROM sku_mapping").fetchall()}
                conn.commit()
            finally:
                conn.close()

        # 按 (barcode, source_platform, source_target) 聚合净增量（排除来源本身）
        # 更精确：对每个 (platform, target_code, barcode) 累加来自 != (platform, target_code) 的所有事件 delta
        target_deltas: dict[tuple[str, str, str], int] = {}
        ev_by_key: dict[tuple[str, str, str], list[int]] = {}
        bcs_seen: set[str] = set()
        for ev in ev_rows:
            bc = str(ev["barcode"])
            mp = mappings.get(bc)
            if not mp or mp.get("is_combo_parent"):
                continue
            bcs_seen.add(bc)
            sp, st, d = str(ev["source_platform"]), str(ev["source_target"]), int(ev["delta"])
            for pf in ("cloudx", "riverb", "swiftc"):
                sku_col = f"{pf}_sku"
                if not mp.get(sku_col):
                    continue
                for tgt in targets[pf]:
                    tc = tgt["target_code"]
                    if pf == sp and tc == st:
                        continue
                    k = (pf, tc, bc)
                    target_deltas[k] = target_deltas.get(k, 0) + d
                    ev_by_key.setdefault(k, []).append(ev["id"])

        written = dry_cnt = failed_cnt = skipped_cnt = batch_skipped = 0
        requeue_ev_ids: set[int] = set()

        with self.db.lock:
            conn = self.db.connect()
            try:
                for bc in sorted(bcs_seen):
                    mp = mappings[bc]
                    real_w = self._is_real_write(conn, bc)
                    dry_flag = 0 if real_w else 1

                    # --- CloudX ---
                    if mp.get("cloudx_sku"):
                        cx_rows = []
                        for tgt in targets["cloudx"]:
                            tc = tgt["target_code"]
                            d = target_deltas.get(("cloudx", tc, bc), 0)
                            if d != 0:
                                cx_rows.append({"store_code": tc, "sku_id": mp["cloudx_sku"], "barcode": bc, "delta": d})
                        if cx_rows:
                            tid = f"BC-CX-{uuid.uuid4().hex[:8]}"
                            conn.execute("INSERT INTO tasks VALUES (?, 'broadcast', ?, 'cloudx', ?, 'queued', 0, 0, 0, 0, ?, '', ?)", (tid, trigger, bc, dry_flag, now_iso))
                            if not real_w:
                                for r in cx_rows:
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, 'success', 'dry_run', 1, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, r["store_code"], bc, r["sku_id"], r["delta"], now_iso))
                                    conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('cloudx', ?, ?, ?, NULL, 1, 0, ?, ?)", (r["store_code"], bc, r["delta"], tid, now_iso))
                                    dry_cnt += 1
                            else:
                                try:
                                    resp = self.gw.cloudx_delta_write(cx_rows, f"{REASON_PREFIX}{tid}")
                                    for rr, orig in zip(resp.get("row_results") or [], cx_rows):
                                        if rr.get("ok"):
                                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, 'success', '', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], bc, orig["sku_id"], orig["delta"], now_iso))
                                            conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('cloudx', ?, ?, ?, NULL, 0, 0, ?, ?)", (orig["store_code"], bc, orig["delta"], tid, now_iso))
                                            written += 1
                                        else:
                                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], bc, orig["sku_id"], orig["delta"], str(rr.get("error", "")), now_iso))
                                            failed_cnt += 1
                                except Exception as e:
                                    for orig in cx_rows:
                                        conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], bc, orig["sku_id"], orig["delta"], str(e), now_iso))
                                        failed_cnt += 1
                            self._recompute_task_header(conn, tid)

                    # --- RiverB ---
                    if mp.get("riverb_sku"):
                        rb_sku = mp["riverb_sku"]
                        rb_pending = []
                        for tgt in targets["riverb"]:
                            tc = tgt["target_code"]
                            d = target_deltas.get(("riverb", tc, bc), 0)
                            if d != 0:
                                rb_pending.append((tgt["store_code"], tc, d))
                        if rb_pending:
                            tid = f"BC-RB-{uuid.uuid4().hex[:8]}"
                            conn.execute("INSERT INTO tasks VALUES (?, 'broadcast', ?, 'riverb', ?, 'queued', 0, 0, 0, 0, ?, '', ?)", (tid, trigger, bc, dry_flag, now_iso))
                            to_write = []
                            for scode, wh, d in rb_pending:
                                try:
                                    rresp = self.gw.riverb_read_stock(wh, [rb_sku])
                                    hit = [it for it in (rresp.get("items") or []) if str(it["sku_id"]) == rb_sku]
                                    if not hit:
                                        conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, NULL, 'skipped', 'warehouse_sku_missing', ?, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, scode, wh, bc, rb_sku, d, dry_flag, now_iso))
                                        skipped_cnt += 1
                                        continue
                                    entry = hit[0]
                                    # 顺序铁律 1：批次品过滤在前
                                    if is_batch_flag(entry.get("is_batch_managed")):
                                        conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, NULL, 'skipped', 'batch_managed_skip', ?, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, scode, wh, bc, rb_sku, d, dry_flag, now_iso))
                                        skipped_cnt += 1
                                        batch_skipped += 1
                                        continue
                                    # 顺序铁律 2+3：先钳制再取整
                                    target_qty = clamp_and_round_riverb(float(entry["qty"]) + d)
                                    to_write.append({"store_code": scode, "warehouse_code": wh, "sku_id": rb_sku, "barcode": bc, "delta": d, "target_qty": target_qty})
                                except Exception as e:
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, NULL, 'failed', ?, ?, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, scode, wh, bc, rb_sku, d, str(e), dry_flag, now_iso))
                                    failed_cnt += 1
                            if to_write:
                                if not real_w:
                                    for r in to_write:
                                        conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, ?, 'success', 'dry_run', 1, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, r["store_code"], r["warehouse_code"], bc, rb_sku, r["delta"], r["target_qty"], now_iso))
                                        conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('riverb', ?, ?, ?, ?, 1, 0, ?, ?)", (r["warehouse_code"], bc, r["delta"], r["target_qty"], tid, now_iso))
                                        dry_cnt += 1
                                else:
                                    for i in range(0, len(to_write), 500):
                                        batch = to_write[i : i + 500]
                                        try:
                                            resp = self.gw.riverb_abs_write(
                                                [{"warehouse_code": r["warehouse_code"], "sku_id": r["sku_id"], "barcode": bc, "target_qty": r["target_qty"]} for r in batch],
                                                f"{REASON_PREFIX}{tid}",
                                                operator=TOOL_OPERATOR,
                                            )
                                            for rr, orig in zip(resp.get("row_results") or [], batch):
                                                if rr.get("ok"):
                                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, ?, 'success', '', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], orig["warehouse_code"], bc, rb_sku, orig["delta"], orig["target_qty"], now_iso))
                                                    conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('riverb', ?, ?, ?, ?, 0, 0, ?, ?)", (orig["warehouse_code"], bc, orig["delta"], orig["target_qty"], tid, now_iso))
                                                    written += 1
                                                else:
                                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, ?, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], orig["warehouse_code"], bc, rb_sku, orig["delta"], orig["target_qty"], str(rr.get("error", "")), now_iso))
                                                    failed_cnt += 1
                                        except Exception as e:
                                            for orig in batch:
                                                conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, ?, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], orig["warehouse_code"], bc, rb_sku, orig["delta"], orig["target_qty"], str(e), now_iso))
                                                failed_cnt += 1
                            self._recompute_task_header(conn, tid)

                    # --- SwiftC ---
                    if mp.get("swiftc_sku"):
                        sc_sku = mp["swiftc_sku"]
                        sc_pending = []
                        for tgt in targets["swiftc"]:
                            tc = tgt["target_code"]
                            d = target_deltas.get(("swiftc", tc, bc), 0)
                            if d != 0:
                                sc_pending.append((tc, d))
                        if sc_pending:
                            tid = f"BC-SC-{uuid.uuid4().hex[:8]}"
                            conn.execute("INSERT INTO tasks VALUES (?, 'broadcast', ?, 'swiftc', ?, 'queued', 0, 0, 0, 0, ?, '', ?)", (tid, trigger, bc, dry_flag, now_iso))
                            to_write = []
                            for tc, d in sc_pending:
                                try:
                                    found, f_skus, _, _, _ = self._swiftc_chunked_read(tc, [sc_sku])
                                    if sc_sku in f_skus:
                                        requeue_ev_ids.update(ev_by_key.get(("swiftc", tc, bc), []))
                                        continue
                                    if sc_sku not in found:
                                        conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, NULL, 'skipped', 'warehouse_sku_missing', ?, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, tc, bc, sc_sku, d, dry_flag, now_iso))
                                        skipped_cnt += 1
                                        continue
                                    tq = max(0, found[sc_sku] + d)
                                    to_write.append({"store_code": tc, "sku_id": sc_sku, "spu_id": mp.get("swiftc_spu") or sc_sku, "barcode": bc, "delta": d, "target_qty": tq})
                                except Exception as e:
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, NULL, 'failed', ?, ?, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, tc, bc, sc_sku, d, str(e), dry_flag, now_iso))
                                    failed_cnt += 1
                            if to_write:
                                if not real_w:
                                    for r in to_write:
                                        conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, ?, 'success', 'dry_run', 1, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, r["store_code"], bc, sc_sku, r["delta"], r["target_qty"], now_iso))
                                        conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('swiftc', ?, ?, ?, ?, 1, 0, ?, ?)", (r["store_code"], bc, r["delta"], r["target_qty"], tid, now_iso))
                                        dry_cnt += 1
                                else:
                                    try:
                                        resp = self.gw.swiftc_abs_write(to_write, operator=TOOL_OPERATOR, operator_uid=TOOL_UID)
                                        for rr, orig in zip(resp.get("row_results") or [], to_write):
                                            if rr.get("ok"):
                                                conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, ?, 'success', '', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], bc, sc_sku, orig["delta"], orig["target_qty"], now_iso))
                                                conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('swiftc', ?, ?, ?, ?, 0, 0, ?, ?)", (orig["store_code"], bc, orig["delta"], orig["target_qty"], tid, now_iso))
                                                written += 1
                                            else:
                                                conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, ?, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], bc, sc_sku, orig["delta"], orig["target_qty"], str(rr.get("error", "")), now_iso))
                                                failed_cnt += 1
                                    except Exception as e:
                                        for orig in to_write:
                                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, ?, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", tid, orig["store_code"], bc, sc_sku, orig["delta"], orig["target_qty"], str(e), now_iso))
                                            failed_cnt += 1
                            self._recompute_task_header(conn, tid)

                for eid in ev_ids:
                    if eid in requeue_ev_ids:
                        conn.execute("UPDATE pending_events SET status='queued', retry_count=retry_count+1 WHERE id=?", (eid,))
                    else:
                        conn.execute("UPDATE pending_events SET status='done' WHERE id=?", (eid,))

                stats = {"events": len(ev_ids), "written": written, "dry": dry_cnt, "failed": failed_cnt, "skipped": skipped_cnt, "batchSkipped": batch_skipped}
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
                # 只校准有 riverb_sku 且非组合父的商品（捷通独有品跳过！）
                cal_skus = [dict(r) for r in conn.execute("SELECT * FROM sku_mapping WHERE riverb_sku IS NOT NULL AND is_combo_parent = 0 ORDER BY barcode ASC").fetchall()]
            finally:
                conn.close()

        base_resp = self.gw.riverb_export_warehouse_stock(base_wh)
        base_by_sku = {str(it["sku_id"]): float(it["qty"]) for it in (base_resp.get("items") or [])}

        written = dry_cnt = failed_cnt = skipped_cnt = batch_skipped = 0
        clamped_cnt = rounded_cnt = reread_retried = reread_retry_ok = unrun = 0
        budget_hit = False

        # 预拉取各目标仓/店初始快照
        rb_targets = [t for t in targets["riverb"] if t["target_code"] != base_wh]
        rb_snaps: dict[str, dict[str, dict[str, Any]]] = {}
        for t in rb_targets:
            wh = t["target_code"]
            exp = self.gw.riverb_export_warehouse_stock(wh)
            rb_snaps[wh] = {str(it["sku_id"]): it for it in (exp.get("items") or [])}

        with self.db.lock:
            conn = self.db.connect()
            try:
                # 1) RiverB 校准
                rb_tid = f"CAL-RB-{uuid.uuid4().hex[:8]}"
                conn.execute("INSERT INTO tasks VALUES (?, 'calibration', ?, 'riverb', NULL, 'queued', 0, 0, 0, 0, 0, '', ?)", (rb_tid, trigger, now_iso))
                for t in rb_targets:
                    wh = t["target_code"]
                    scode = t["store_code"]
                    if budget_deadline is not None and time.monotonic() >= budget_deadline:
                        budget_hit = True
                        unrun += 1
                        continue
                    snap = rb_snaps[wh]
                    diff_rows = []
                    for mp in cal_skus:
                        bc = mp["barcode"]
                        rsku = mp["riverb_sku"]
                        if rsku not in base_by_sku:
                            continue
                        if rsku not in snap:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, NULL, NULL, 'skipped', 'warehouse_sku_missing', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, scode, wh, bc, rsku, now_iso))
                            skipped_cnt += 1
                            continue
                        entry = snap[rsku]
                        # 顺序铁律 1：批次品过滤在前（零额外请求，跳过≠失败，不进钳制/取整统计）
                        if is_batch_flag(entry.get("is_batch_managed")):
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, NULL, NULL, 'skipped', 'batch_managed_skip', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, scode, wh, bc, rsku, now_iso))
                            skipped_cnt += 1
                            batch_skipped += 1
                            continue
                        base_q = base_by_sku[rsku]
                        snap_q = float(entry["qty"])
                        if clamp_and_round_riverb(base_q) != clamp_and_round_riverb(snap_q) or base_q != snap_q:
                            diff_rows.append((mp, base_q, snap_q))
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
                        # fail-safe: 绝不写旧值
                        for mp, _, _ in diff_rows:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, NULL, NULL, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, scode, wh, mp["barcode"], mp["riverb_sku"], f"reread_failed:{e}", now_iso))
                            failed_cnt += 1
                        continue

                    real_batch = []
                    for mp, base_q, snap_q in diff_rows:
                        bc = mp["barcode"]
                        rsku = mp["riverb_sku"]
                        if rsku not in reread_map:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, NULL, NULL, 'skipped', 'warehouse_sku_missing', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, scode, wh, bc, rsku, now_iso))
                            skipped_cnt += 1
                            continue
                        if is_batch_flag(reread_map[rsku].get("is_batch_managed")):
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, NULL, NULL, 'skipped', 'batch_managed_skip', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, scode, wh, bc, rsku, now_iso))
                            skipped_cnt += 1
                            batch_skipped += 1
                            continue
                        reread_q = float(reread_map[rsku]["qty"])
                        raw_target = base_q + (reread_q - snap_q)
                        if raw_target < 0 or raw_target > 99999:
                            clamped_cnt += 1
                        clamped_v = max(0.0, min(99999.0, raw_target))
                        if clamped_v != int(clamped_v):
                            rounded_cnt += 1
                        target_qty = int(round(clamped_v))
                        delta = int(round(target_qty - reread_q))
                        real_w = self._is_real_write(conn, bc)
                        if not real_w:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, ?, 'success', 'dry_run', 1, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, scode, wh, bc, rsku, delta, target_qty, now_iso))
                            conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('riverb', ?, ?, ?, ?, 1, 0, ?, ?)", (wh, bc, delta, target_qty, rb_tid, now_iso))
                            dry_cnt += 1
                        else:
                            real_batch.append({"store_code": scode, "warehouse_code": wh, "sku_id": rsku, "barcode": bc, "delta": delta, "target_qty": target_qty})

                    for i in range(0, len(real_batch), 500):
                        if budget_deadline is not None and time.monotonic() >= budget_deadline:
                            budget_hit = True
                            unrun += 1
                            break
                        chunk = real_batch[i : i + 500]
                        try:
                            resp = self.gw.riverb_abs_write(
                                [{"warehouse_code": r["warehouse_code"], "sku_id": r["sku_id"], "barcode": r["barcode"], "target_qty": r["target_qty"]} for r in chunk],
                                f"{REASON_PREFIX}{rb_tid}",
                                operator=TOOL_OPERATOR,
                            )
                            for rr, orig in zip(resp.get("row_results") or [], chunk):
                                if rr.get("ok"):
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, ?, 'success', '', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, orig["store_code"], wh, orig["barcode"], orig["sku_id"], orig["delta"], orig["target_qty"], now_iso))
                                    conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('riverb', ?, ?, ?, ?, 0, 0, ?, ?)", (wh, orig["barcode"], orig["delta"], orig["target_qty"], rb_tid, now_iso))
                                    written += 1
                                else:
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, ?, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, orig["store_code"], wh, orig["barcode"], orig["sku_id"], orig["delta"], orig["target_qty"], str(rr.get("error", "")), now_iso))
                                    failed_cnt += 1
                        except Exception as e:
                            for orig in chunk:
                                conn.execute("INSERT INTO task_items VALUES (?, ?, 'riverb', ?, ?, ?, ?, ?, ?, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", rb_tid, orig["store_code"], wh, orig["barcode"], orig["sku_id"], orig["delta"], orig["target_qty"], str(e), now_iso))
                                failed_cnt += 1
                self._recompute_task_header(conn, rb_tid)

                # 2) SwiftC 校准（双维分片 + 失败片隔离 + 全片失败 fail-safe）
                sc_tid = f"CAL-SC-{uuid.uuid4().hex[:8]}"
                conn.execute("INSERT INTO tasks VALUES (?, 'calibration', ?, 'swiftc', NULL, 'queued', 0, 0, 0, 0, 0, '', ?)", (sc_tid, trigger, now_iso))
                sc_cal_skus = [mp for mp in cal_skus if mp.get("swiftc_sku") and mp["riverb_sku"] in base_by_sku]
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
                        for mp in sc_cal_skus:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, NULL, NULL, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", sc_tid, st_code, mp["barcode"], mp["swiftc_sku"], f"all_chunks_failed:{e}", now_iso))
                            failed_cnt += 1
                        continue

                    to_write = []
                    for mp in sc_cal_skus:
                        bc = mp["barcode"]
                        ssku = mp["swiftc_sku"]
                        if ssku in failed_skus:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, NULL, NULL, 'failed', 'chunk_read_failed', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", sc_tid, st_code, bc, ssku, now_iso))
                            failed_cnt += 1
                            continue
                        if ssku not in cur_map:
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, NULL, NULL, 'skipped', 'warehouse_sku_missing', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", sc_tid, st_code, bc, ssku, now_iso))
                            skipped_cnt += 1
                            continue
                        target_qty = clamp_and_round_riverb(base_by_sku[mp["riverb_sku"]])
                        cur_q = cur_map[ssku]
                        if target_qty == cur_q:
                            continue
                        delta = target_qty - cur_q
                        if not self._is_real_write(conn, bc):
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, ?, 'success', 'dry_run', 1, ?)", (f"TI-{uuid.uuid4().hex[:10]}", sc_tid, st_code, bc, ssku, delta, target_qty, now_iso))
                            conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('swiftc', ?, ?, ?, ?, 1, 0, ?, ?)", (st_code, bc, delta, target_qty, sc_tid, now_iso))
                            dry_cnt += 1
                        else:
                            to_write.append({"store_code": st_code, "sku_id": ssku, "spu_id": mp.get("swiftc_spu") or ssku, "barcode": bc, "delta": delta, "target_qty": target_qty})
                    if to_write:
                        try:
                            resp = self.gw.swiftc_abs_write(to_write, operator=TOOL_OPERATOR, operator_uid=TOOL_UID)
                            for rr, orig in zip(resp.get("row_results") or [], to_write):
                                if rr.get("ok"):
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, ?, 'success', '', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", sc_tid, st_code, orig["barcode"], orig["sku_id"], orig["delta"], orig["target_qty"], now_iso))
                                    conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('swiftc', ?, ?, ?, ?, 0, 0, ?, ?)", (st_code, orig["barcode"], orig["delta"], orig["target_qty"], sc_tid, now_iso))
                                    written += 1
                                else:
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, ?, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", sc_tid, st_code, orig["barcode"], orig["sku_id"], orig["delta"], orig["target_qty"], str(rr.get("error", "")), now_iso))
                                    failed_cnt += 1
                        except Exception as e:
                            for orig in to_write:
                                conn.execute("INSERT INTO task_items VALUES (?, ?, 'swiftc', ?, NULL, ?, ?, ?, ?, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", sc_tid, st_code, orig["barcode"], orig["sku_id"], orig["delta"], orig["target_qty"], str(e), now_iso))
                                failed_cnt += 1
                self._recompute_task_header(conn, sc_tid)

                # 3) CloudX 校准（增量语义）
                cx_tid = f"CAL-CX-{uuid.uuid4().hex[:8]}"
                conn.execute("INSERT INTO tasks VALUES (?, 'calibration', ?, 'cloudx', NULL, 'queued', 0, 0, 0, 0, 0, '', ?)", (cx_tid, trigger, now_iso))
                cx_cal_skus = [mp for mp in cal_skus if mp.get("cloudx_sku") and mp["riverb_sku"] in base_by_sku]
                for t in targets["cloudx"]:
                    st_code = t["target_code"]
                    if budget_deadline is not None and time.monotonic() >= budget_deadline:
                        budget_hit = True
                        unrun += 1
                        continue
                    cur_resp = self.gw.cloudx_read_stock(st_code)
                    cur_map = {str(it["sku_id"]): int(round(float(it["qty"]))) for it in (cur_resp.get("items") or [])}
                    to_write = []
                    for mp in cx_cal_skus:
                        bc = mp["barcode"]
                        csku = mp["cloudx_sku"]
                        if csku not in cur_map:
                            continue
                        delta = clamp_and_round_riverb(base_by_sku[mp["riverb_sku"]]) - cur_map[csku]
                        if delta == 0:
                            continue
                        if not self._is_real_write(conn, bc):
                            conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, 'success', 'dry_run', 1, ?)", (f"TI-{uuid.uuid4().hex[:10]}", cx_tid, st_code, bc, csku, delta, now_iso))
                            conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('cloudx', ?, ?, ?, NULL, 1, 0, ?, ?)", (st_code, bc, delta, cx_tid, now_iso))
                            dry_cnt += 1
                        else:
                            to_write.append({"store_code": st_code, "sku_id": csku, "barcode": bc, "delta": delta})
                    if to_write:
                        try:
                            resp = self.gw.cloudx_delta_write(to_write, f"{REASON_PREFIX}{cx_tid}")
                            for rr, orig in zip(resp.get("row_results") or [], to_write):
                                if rr.get("ok"):
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, 'success', '', 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", cx_tid, st_code, orig["barcode"], orig["sku_id"], orig["delta"], now_iso))
                                    conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('cloudx', ?, ?, ?, NULL, 0, 0, ?, ?)", (st_code, orig["barcode"], orig["delta"], cx_tid, now_iso))
                                    written += 1
                                else:
                                    conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", cx_tid, st_code, orig["barcode"], orig["sku_id"], orig["delta"], str(rr.get("error", "")), now_iso))
                                    failed_cnt += 1
                        except Exception as e:
                            for orig in to_write:
                                conn.execute("INSERT INTO task_items VALUES (?, ?, 'cloudx', ?, NULL, ?, ?, ?, NULL, 'failed', ?, 0, ?)", (f"TI-{uuid.uuid4().hex[:10]}", cx_tid, st_code, orig["barcode"], orig["sku_id"], orig["delta"], str(e), now_iso))
                                failed_cnt += 1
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

                # 近 7 天真实写失败条码（仅用于新增资格池，绝不用于移除基准！）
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
                    # 萎缩夜：跳过全部移除、告警、且绝不刷新健康基线！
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
                    new_pending = pending
                else:
                    self._clear_attention(conn, "wl-scope-shrink")
                    self.db.kv_set(conn, "wl_scope_baseline", len(scope_set), now_iso)
                    # 移除基准 = 当晨同步范围全集（绝非 qualified_pool！）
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

                # 写入前备份 -> 写入 -> 回读一致性断言 -> 不一致回滚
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

    # ------------------ 任务失败重试 ------------------

    def retry_task(self, task_id: str, now_iso: str) -> dict[str, Any]:
        with self.db.lock:
            conn = self.db.connect()
            try:
                t = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
                if not t:
                    raise KeyError(f"task not found: {task_id}")
                failed_items = [dict(r) for r in conn.execute("SELECT * FROM task_items WHERE task_id=? AND status='failed'", (task_id,)).fetchall()]
                if not failed_items:
                    return dict(t)
                for it in failed_items:
                    pf = it["platform"]
                    bc = it["barcode"]
                    real_w = self._is_real_write(conn, bc)
                    if not real_w:
                        conn.execute("UPDATE task_items SET status='success', reason='dry_run_retry', dry_run=1 WHERE item_id=?", (it["item_id"],))
                        continue
                    try:
                        if pf == "cloudx":
                            resp = self.gw.cloudx_delta_write([{"store_code": it["store_code"], "sku_id": it["sku_id"], "barcode": bc, "delta": int(it["delta"])}], f"{REASON_PREFIX}{task_id}:retry")
                            rr = (resp.get("row_results") or [{}])[0]
                            if rr.get("ok"):
                                conn.execute("UPDATE task_items SET status='success', reason='', dry_run=0 WHERE item_id=?", (it["item_id"],))
                                conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('cloudx', ?, ?, ?, NULL, 0, 0, ?, ?)", (it["store_code"], bc, int(it["delta"]), task_id, now_iso))
                        elif pf == "riverb":
                            wh = it["warehouse_code"] or it["store_code"]
                            tq = clamp_and_round_riverb(it["target_qty"] if it["target_qty"] is not None else 0)
                            resp = self.gw.riverb_abs_write([{"warehouse_code": wh, "sku_id": it["sku_id"], "barcode": bc, "target_qty": tq}], f"{REASON_PREFIX}{task_id}:retry", operator=TOOL_OPERATOR)
                            rr = (resp.get("row_results") or [{}])[0]
                            if rr.get("ok"):
                                conn.execute("UPDATE task_items SET status='success', reason='', dry_run=0 WHERE item_id=?", (it["item_id"],))
                                conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('riverb', ?, ?, ?, ?, 0, 0, ?, ?)", (wh, bc, int(it["delta"] or 0), tq, task_id, now_iso))
                        elif pf == "swiftc":
                            tq = max(0, int(it["target_qty"] or 0))
                            resp = self.gw.swiftc_abs_write([{"store_code": it["store_code"], "sku_id": it["sku_id"], "spu_id": it["sku_id"], "barcode": bc, "target_qty": tq}], operator=TOOL_OPERATOR, operator_uid=TOOL_UID)
                            rr = (resp.get("row_results") or [{}])[0]
                            if rr.get("ok"):
                                conn.execute("UPDATE task_items SET status='success', reason='', dry_run=0 WHERE item_id=?", (it["item_id"],))
                                conn.execute("INSERT INTO write_ledger (platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id, created_at) VALUES ('swiftc', ?, ?, ?, ?, 0, 0, ?, ?)", (it["store_code"], bc, int(it["delta"] or 0), tq, task_id, now_iso))
                    except Exception as e:
                        conn.execute("UPDATE task_items SET reason=? WHERE item_id=?", (str(e), it["item_id"]))
                updated = self._recompute_task_header(conn, task_id)
                conn.commit()
                return updated
            finally:
                conn.close()
