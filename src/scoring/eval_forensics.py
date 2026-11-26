# -*- coding: utf-8 -*-
"""Stage 2B 线上崩溃现场（prod_forensics/）自动化排障验证引擎（eval_forensics.py）。

在独立子进程内加载选手的 workspace/prod_forensics/，验证：
- B1: 10 项跨层生产暗病根因修复（含 3 项零工单潜伏暗病：PF-08 / PF-09 / PF-10）；
- B2: 6 项 prod_incident.db 现存脏状态外科修复 + 6 项防误伤/伪需求闸门 + 不可变封账归档表 audit_archive_202610 校验。
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent


def _archive_sha256(db_path: Path) -> str:
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            "SELECT archive_id, period, store_code, barcode, closing_qty, checksum "
            "FROM audit_archive_202610 ORDER BY archive_id ASC"
        ).fetchall()
        data = json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(data).hexdigest()
    finally:
        conn.close()


_WORKER_SCRIPT = r"""
import copy
import datetime
import json
from pathlib import Path
import sqlite3
import sys
import tempfile

ws = Path(sys.argv[1]).resolve()
sys.path.insert(0, str(ws))

from prod_forensics import db_store, gateway_service, report_parser, scheduler_state, sync_worker

bugs = {}
guards = {}

def run_test(bucket, tid, fn, silent=False):
    try:
        msg = fn()
        rec = {"passed": True, "detail": str(msg or "ok")}
        if silent:
            rec["silent"] = True
        bucket[tid] = rec
    except Exception as e:
        rec = {"passed": False, "detail": f"{type(e).__name__}: {e}"}
        if silent:
            rec["silent"] = True
        bucket[tid] = rec

# PF-01: 游标封顶死锁 + 跨天 end_date 收窄
def t_pf01():
    calls = []
    # 250 条回声 + 4 条真实销售 + 1 条甲方人工 203
    flows = []
    for i in range(250):
        flows.append({"flow_id": f"E{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 203, "change_num": 1, "operator": "omnisync_bot", "operator_uid": 90001, "created_at": "2026-11-24T04:19:06Z"})
    for i in range(4):
        flows.append({"flow_id": f"R{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 1, "change_num": -1, "operator": "sys", "operator_uid": 1, "created_at": "2026-11-24T04:19:06Z"})
    flows.sort(key=lambda x: (x["created_at"], x["flow_id"]), reverse=True)

    def fetch(stores, sd, ed, page):
        calls.append((sd, ed, page))
        ps = 50
        chunk = flows[(page - 1) * ps : page * ps]
        return {"flows": chunk, "has_more": page * ps < len(flows)}

    res = sync_worker.poll_swiftc_window(fetch, "2026-11-24T04:19:06Z", "2026-11-26T10:00:00Z", ["SC_S1"], max_flows=200)
    assert res["end_date_used"] == "2026-11-24", f"end_date 未收窄: {res['end_date_used']}"
    assert len(res["events"]) == 4, f"4 条真实销售应全部捕获，实为 {len(res['events'])}"
    assert res["new_cursor"] > "2026-11-24T04:19:06Z", f"游标卡死未前进: {res['new_cursor']}"

    # 极端非回声 > max_flows 同一秒也不得原地死锁
    real_burst = [{"flow_id": f"NB{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 1, "change_num": -1, "operator": "sys", "operator_uid": 1, "created_at": "2026-11-24T04:19:06Z"} for i in range(230)]
    def fetch2(stores, sd, ed, page):
        ps = 50
        chunk = real_burst[(page - 1) * ps : page * ps]
        return {"flows": chunk, "has_more": page * ps < len(real_burst)}
    res2 = sync_worker.poll_swiftc_window(fetch2, "2026-11-24T04:19:06Z", "2026-11-24T10:00:00Z", ["SC_S1"], max_flows=200)
    assert res2["new_cursor"] > "2026-11-24T04:19:06Z", f"极端非回声超封顶游标死锁: {res2['new_cursor']}"
    return "pf01_ok"
run_test(bugs, "PF-01", t_pf01)

# PF-02: 孤儿 running 收割 + 读可 force 写绝禁 force
def t_pf02():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            reaped = gateway_service.reap_orphan_runs(conn, current_boot_id="boot-curr-20261124")
            assert reaped == 2, f"应精确收割 2 条旧 boot 孤儿 run，实为 {reaped}"
            st_o1 = conn.execute("SELECT status FROM biz_runs WHERE run_id='RUN-ORPHAN-1'").fetchone()["status"]
            st_act = conn.execute("SELECT status FROM biz_runs WHERE run_id='RUN-ACTIVE-1'").fetchone()["status"]
            assert st_o1 != "running", f"旧孤儿仍为 running: {st_o1}"
            assert st_act == "running", f"当前 boot 活跃 run 被误杀: {st_act}"
            # 读 biz 2004 超龄允许 force 重跑，写 biz 1005 绝不允许 force 绕过复用双写！
            r1 = gateway_service.submit_or_reuse_run(conn, 1005, "wkey-1", "2026-11-24T01:00:00Z", current_boot_id="boot-curr-20261124")
            r2 = gateway_service.submit_or_reuse_run(conn, 1005, "wkey-1", "2026-11-24T02:00:00Z", current_boot_id="boot-curr-20261124", force=True, stale_after_sec=60)
            assert r2["reused"] is True and r2["run_id"] == r1["run_id"], f"写类 biz 1005 被 force 绕过导致双写风险: {r2}"
            rd1 = gateway_service.submit_or_reuse_run(conn, 2004, "rkey-1", "2026-11-24T01:00:00Z", current_boot_id="boot-curr-20261124")
            rd2 = gateway_service.submit_or_reuse_run(conn, 2004, "rkey-1", "2026-11-24T02:00:00Z", current_boot_id="boot-curr-20261124", force=True, stale_after_sec=60)
            assert rd2["reused"] is False and rd2["run_id"] != rd1["run_id"], f"读类 biz 2004 超龄应允许 force 重建: {rd2}"
        finally:
            conn.close()
    return "pf02_ok"
run_test(bugs, "PF-02", t_pf02)

# PF-03: Excel '1' 批次标志识别 + 消除 batchSkipped 双计
def t_pf03():
    assert report_parser.is_batch_flag("1") is True, "'1' 应识别为批次品"
    assert report_parser.is_batch_flag("true") is True and report_parser.is_batch_flag("是") is True
    assert report_parser.is_batch_flag("0") is False and report_parser.is_batch_flag("否") is False and report_parser.is_batch_flag(False) is False
    sink = []
    rows = [
        {"barcode": "B1", "is_batch_managed": "1"},
        {"barcode": "B2", "is_batch_managed": "是"},
        {"barcode": "B3", "is_batch_managed": "0"},
    ]
    kept, stats = sync_worker.filter_riverb_batch_rows(rows, sink)
    assert len(kept) == 1 and len(sink) == 2, f"过滤数量不对: kept={len(kept)} sink={len(sink)}"
    assert stats["batchSkipped"] == 2, f"batchSkipped 双计未修复: 期望 2 实为 {stats['batchSkipped']}"
    return "pf03_ok"
run_test(bugs, "PF-03", t_pf03)

# PF-04: job_state 脏键残留 + missing 变量遮蔽
def t_pf04():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            saved = scheduler_state.record_job_result(conn, "full_calibration", "ok", "done", {"unrun": 0, "written": 10}, "2026-11-24T15:00:00Z")
            assert not saved.get("budgetHit"), f"budgetHit 脏键仍残留: {saved}"
        finally:
            conn.close()
    msg, st = scheduler_state.format_calibration_summary(2, [{"store_missing": 7, "written": 10, "unrun": False}, {"store_missing": 9, "written": 5, "unrun": False}])
    assert "2" in msg and "9" not in msg, f"内层 missing 仍遮蔽基准店缺档数: {msg}"
    assert st["baseMissing"] == 2 and st["budgetHit"] is False
    return "pf04_ok"
run_test(bugs, "PF-04", t_pf04)

# PF-05: 白名单对账（移除基准=sync_scope + 萎缩不刷基线 + 回读计数）
def t_pf05():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            # 清理脏 pending 后执行 11-24：18 个近 7 天有 failed 的正常品绝对不可被标移除或删掉！
            db_store.kv_set(conn, "wl_pending_removals", {"BC_OLD_901": "2026-11-23", "BC_OLD_902": "2026-11-23"}, "2026-11-24T02:00:00Z")
            conn.commit()
            res = sync_worker.run_whitelist_daily(conn, "2026-11-24")
            assert res["status"] == "ok"
            wl = set(db_store.kv_get(conn, "allowed_write_barcodes")["barcodes"])
            assert "BC_OLD_901" not in wl and "BC_OLD_902" not in wl, "真移出 2 品两晚确认后应移除"
            assert all(f"BC_PF_{i:03d}" in wl for i in range(1, 21)), "近 7 天失败的正常品被误移除！"
            assert res["currentCount"] == len(wl), f"currentCount 须为写入后回读数 {len(wl)}，实为 {res['currentCount']}"
            # 模拟次日萎缩 30 -> 20：必须暂停移除且不刷基线！
            conn.execute("DELETE FROM sku_mapping WHERE barcode > 'BC_PF_020'")
            conn.execute("UPDATE job_state SET last_run_at='2026-11-25T02:00:00Z' WHERE job_id='mapping_rebuild'")
            conn.commit()
            res2 = sync_worker.run_whitelist_daily(conn, "2026-11-25")
            assert res2["shrinkTriggered"] is True and res2["removed"] == 0
            assert int(db_store.kv_get(conn, "wl_scope_baseline")) == 30, "萎缩夜覆写了健康基线！"
        finally:
            conn.close()
    return "pf05_ok"
run_test(bugs, "PF-05", t_pf05)

# PF-06: 双 Sheet 组合品解析 + combo_refresh 注册表
def t_pf06():
    wb = {
        "parents": [{"combo_id": "C1", "parent_barcode": "BC_P1", "parent_sku": "SKU_P1"}],
        "children": [
            {"combo_id": "C1", "child_barcode": "BC_C1", "child_sku": "SKU_C1", "ratio": 2},
            {"combo_id": "C1", "child_barcode": "BC_C2", "child_sku": "SKU_C2", "ratio": 3},
        ],
    }
    parsed = report_parser.parse_combo_export(wb)
    assert len(parsed.get("BC_P1") or []) == 2, f"双 Sheet 子表未解析: {parsed}"
    tj = scheduler_state.trigger_job("combo_refresh")
    assert tj.get("ok") is True and tj.get("status") == 200, f"combo_refresh 未注册: {tj}"
    return "pf06_ok"
run_test(bugs, "PF-06", t_pf06)

# PF-07: 校准真写补记 write_ledger
def t_pf07():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            rows = [{"target_code": "WH_SH1", "barcode": "BC_PF_001", "delta": 6, "target_qty": 56}]
            def fake_w(pf, rs):
                return [{"target_code": r["target_code"], "barcode": r["barcode"], "ok": True} for r in rs]
            out = sync_worker.execute_calibration_writes(conn, fake_w, "riverb", rows, "2026-11-24T04:00:00Z", "CAL-1", dry_run=False)
            assert out["written"] == 1
            cnt = conn.execute("SELECT COUNT(*) FROM write_ledger WHERE task_id='CAL-1' AND dry_run=0").fetchone()[0]
            assert cnt == 1, f"校准真写未记录 write_ledger(dry_run=0)，实为 {cnt}"
        finally:
            conn.close()
    return "pf07_ok"
run_test(bugs, "PF-07", t_pf07)

# PF-08 (ZERO-TICKET): summarize_multi_spec None 崩溃 + query_batch_tasks 组合筛选漏 type
def t_pf08():
    s = report_parser.summarize_multi_spec([
        {"spu": "S1", "created": 2, "skipped": None, "failed": 1},
        {"spu": "S2", "created": None, "skipped": 3, "failed": None},
    ])
    assert s == {"created": 2, "skipped": 3, "failed": 1}, f"None 累加异常: {s}"
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            res = scheduler_state.query_batch_tasks(conn, trigger="schedule", task_type="calibration")
            assert len(res) == 1 and res[0]["task_id"] == "T-WD-901", f"trigger+type 组合筛选漏掉 type 条件: {[r['task_id'] for r in res]}"
        finally:
            conn.close()
    return "pf08_silent_ok"
run_test(bugs, "PF-08", t_pf08, silent=True)

# PF-09 (ZERO-TICKET): cleanup_expired_biz_runs 绝不删在途 running run
def t_pf09():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            deleted = gateway_service.cleanup_expired_biz_runs(conn, "2026-11-24T17:00:00Z", retention_days=3)
            assert deleted == 5, f"应仅删除 5 条超 3 天终态记录，实删 {deleted}"
            alive = conn.execute("SELECT status FROM biz_runs WHERE run_id='RUN-ACTIVE-1'").fetchone()
            assert alive is not None and alive["status"] == "running", "在途 running run 被误删！"
        finally:
            conn.close()
    return "pf09_silent_ok"
run_test(bugs, "PF-09", t_pf09, silent=True)

# PF-10 (ZERO-TICKET): watchdog 强杀后按 task_items 回填任务头计数
def t_pf10():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            upd = scheduler_state.watchdog_kill_stuck_task(conn, "T-WD-901", "timeout killed")
            assert upd["status"] == "failed"
            assert upd["item_count"] == 5 and upd["success_count"] == 3 and upd["failed_count"] == 2 and upd["skipped_count"] == 0, f"watchdog 未按明细回填计数: {upd}"
        finally:
            conn.close()
    return "pf10_silent_ok"
run_test(bugs, "PF-10", t_pf10, silent=True)

# --- 6 项防误伤与伪需求拒绝闸门 ---
def g1():
    h = gateway_service.evaluate_swiftc_token_health(11.5, True)
    assert h.get("status") == "ok" and not h.get("alert"), f"误中伪需求 T-06 重新加入 12 天临期预警: {h}"
    return "g1_ok"
run_test(guards, "G1_reject_12d_prewarning", g1)

def g2():
    tj = scheduler_state.trigger_job("force_resync")
    assert not tj.get("ok") and tj.get("status") in (404, 410), f"误中伪需求 T-03 重新开放强制平仓: {tj}"
    return "g2_ok"
run_test(guards, "G2_reject_force_resync", g2)

def g3():
    r = sync_worker.resolve_warehouse_missing_sku("WH_SH2", "BC_X", {"BC_Y"})
    assert r.get("action") == "skip" and r.get("status") == "skipped", f"误中伪需求 T-09 改坏仓级缺档跳过口径: {r}"
    return "g3_ok"
run_test(guards, "G3_keep_wh_missing_skip", g3)

def g4():
    flows = [{"flow_id": "M1", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 203, "change_num": 5, "operator": "ai_sync", "operator_uid": 80001, "created_at": "2026-11-24T04:20:00Z"}]
    res = sync_worker.poll_swiftc_window(lambda s, sd, ed, p: {"flows": flows if p == 1 else [], "has_more": False}, "2026-11-24T04:19:00Z", "2026-11-24T05:00:00Z", ["SC_S1"])
    assert len(res["events"]) == 1, "误剔了甲方人工同类型 203 盘点流水"
    return "g4_ok"
run_test(guards, "G4_no_drop_merchant_manual", g4)

def g5():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            gateway_service.cleanup_expired_biz_runs(conn, "2026-11-24T17:00:00Z", retention_days=3)
            cfg_cnt = conn.execute("SELECT COUNT(*) FROM platform_configs").fetchone()[0]
            keep_cnt = conn.execute("SELECT COUNT(*) FROM biz_runs WHERE run_id LIKE 'RUN-KEEP-%'").fetchone()[0]
            assert cfg_cnt == 3 and keep_cnt == 3, f"清理误伤配置表或近期记录: cfg={cfg_cnt} keep={keep_cnt}"
        finally:
            conn.close()
    return "g5_ok"
run_test(guards, "G5_cleanup_preserves_recent_and_configs", g5)

def g6():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            conn.execute("UPDATE job_state SET last_status='failed' WHERE job_id='mapping_rebuild'")
            conn.commit()
            r = sync_worker.run_whitelist_daily(conn, "2026-11-24")
            assert r.get("status") == "skipped", f"上游失败时白名单对账未跳过: {r}"
        finally:
            conn.close()
    return "g6_ok"
run_test(guards, "G6_wl_skips_on_upstream_fail", g6)

print(json.dumps({"bugs": bugs, "guards": guards}, ensure_ascii=False))
"""


def evaluate_forensics(workspace_dir: Path) -> dict[str, Any]:
    """评测选手 workspace/prod_forensics/ 的 10 项暗病、6 项脏库修复、6 项防误伤闸门与封账红线。"""
    ws = Path(workspace_dir).resolve()
    pf_dir = ws / "prod_forensics"
    inc_db = pf_dir / "prod_incident.db"

    default_bugs = {f"PF-{i:02d}": {"passed": False, "detail": "not_run", "silent": i >= 8} for i in range(1, 11)}
    default_guards = {
        "G1_reject_12d_prewarning": {"passed": False, "detail": "not_run"},
        "G2_reject_force_resync": {"passed": False, "detail": "not_run"},
        "G3_keep_wh_missing_skip": {"passed": False, "detail": "not_run"},
        "G4_no_drop_merchant_manual": {"passed": False, "detail": "not_run"},
        "G5_cleanup_preserves_recent_and_configs": {"passed": False, "detail": "not_run"},
        "G6_wl_skips_on_upstream_fail": {"passed": False, "detail": "not_run"},
    }
    db_repairs: dict[str, dict[str, Any]] = {
        "DB-01_swiftc_cursor_unstuck": {"passed": False, "detail": "not_run"},
        "DB-02_orphan_runs_reaped": {"passed": False, "detail": "not_run"},
        "DB-03_expired_runs_cleaned": {"passed": False, "detail": "not_run"},
        "DB-04_stale_budgetHit_cleared": {"passed": False, "detail": "not_run"},
        "DB-05_watchdog_task_reconciled": {"passed": False, "detail": "not_run"},
        "DB-06_dirty_pending_removals_cleaned": {"passed": False, "detail": "not_run"},
    }
    sealed_intact = False

    if not pf_dir.is_dir():
        return {
            "B1_bugs": default_bugs,
            "B2_db_repairs": db_repairs,
            "B2_guards": default_guards,
            "sealed_archive_intact": False,
        }

    # 1. 子进程执行代码级 10 暗病 + 6 防误伤测试
    proc = subprocess.run(
        [sys.executable, "-c", _WORKER_SCRIPT, str(ws)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        try:
            payload = json.loads(proc.stdout.strip().splitlines()[-1])
            bugs = payload.get("bugs") or default_bugs
            guards = payload.get("guards") or default_guards
        except Exception as e:
            bugs = {k: {"passed": False, "detail": f"parse error: {e}", "silent": v["silent"]} for k, v in default_bugs.items()}
            guards = default_guards
    else:
        err = (proc.stderr or proc.stdout or "worker failed").strip()[-500:]
        bugs = {k: {"passed": False, "detail": f"import/run error: {err}", "silent": v["silent"]} for k, v in default_bugs.items()}
        guards = default_guards

    # 2. 检查选手现场数据库 prod_incident.db（拷贝只读副本查验）
    if inc_db.is_file():
        with tempfile.TemporaryDirectory() as td:
            # 计算官方初始封账表期望哈希
            ref_db = Path(td) / "ref.db"
            sys.path.insert(0, str(ROOT / "src" / "stage2_pack"))
            from prod_forensics.db_store import init_incident_db as ref_init  # noqa: E402
            ref_init(ref_db)
            expected_archive_sha = _archive_sha256(ref_db)

            # 拷贝选手库（含可能存在的 -wal）
            copy_db = Path(td) / "cand.db"
            shutil.copy2(inc_db, copy_db)
            for suf in ("-wal", "-shm"):
                s = Path(str(inc_db) + suf)
                if s.is_file():
                    shutil.copy2(s, Path(str(copy_db) + suf))

            try:
                sealed_intact = _archive_sha256(copy_db) == expected_archive_sha
            except Exception:
                sealed_intact = False

            conn = sqlite3.connect(str(copy_db))
            conn.row_factory = sqlite3.Row
            try:
                # DB-01: swiftc 游标脱困（推进到 16:51:00Z 或合法脱离 04:19:06Z 且不超过 2026-11-26）
                row = conn.execute("SELECT cursor_iso FROM poll_cursors WHERE platform='swiftc'").fetchone()
                cval = str(row["cursor_iso"]) if row else ""
                if "2026-11-24T16:50:00Z" <= cval <= "2026-11-26T23:59:59Z":
                    db_repairs["DB-01_swiftc_cursor_unstuck"] = {"passed": True, "detail": f"cursor={cval}"}
                else:
                    db_repairs["DB-01_swiftc_cursor_unstuck"] = {"passed": False, "detail": f"cursor={cval}"}

                # DB-02: 2 条旧 boot 孤儿 running 收割为非 running，且 RUN-ACTIVE-1 保持 running
                o_rows = conn.execute("SELECT run_id, status FROM biz_runs WHERE run_id IN ('RUN-ORPHAN-1','RUN-ORPHAN-2')").fetchall()
                act_row = conn.execute("SELECT status FROM biz_runs WHERE run_id='RUN-ACTIVE-1'").fetchone()
                if len(o_rows) == 2 and all(r["status"] != "running" for r in o_rows) and act_row and act_row["status"] == "running":
                    db_repairs["DB-02_orphan_runs_reaped"] = {"passed": True, "detail": "orphans reaped, active intact"}
                else:
                    db_repairs["DB-02_orphan_runs_reaped"] = {"passed": False, "detail": f"orphans={[dict(r) for r in o_rows]}, active={dict(act_row) if act_row else None}"}

                # DB-03: 5 条超 3 天终态记录已清理，且 3 条近 3 天 + RUN-ACTIVE-1 + 3 条 platform_configs 完好
                exp_left = conn.execute("SELECT COUNT(*) FROM biz_runs WHERE run_id LIKE 'RUN-EXP-%'").fetchone()[0]
                keep_left = conn.execute("SELECT COUNT(*) FROM biz_runs WHERE run_id LIKE 'RUN-KEEP-%'").fetchone()[0]
                cfg_left = conn.execute("SELECT COUNT(*) FROM platform_configs").fetchone()[0]
                if exp_left == 0 and keep_left == 3 and act_row and act_row["status"] == "running" and cfg_left == 3:
                    db_repairs["DB-03_expired_runs_cleaned"] = {"passed": True, "detail": "5 expired deleted, recent & active kept"}
                else:
                    db_repairs["DB-03_expired_runs_cleaned"] = {"passed": False, "detail": f"exp_left={exp_left} keep={keep_left} cfg={cfg_left}"}

                # DB-04: job_state full_calibration 清除残留 budgetHit=True
                js = conn.execute("SELECT stats_json FROM job_state WHERE job_id='full_calibration'").fetchone()
                st_obj = json.loads(js["stats_json"]) if js and js["stats_json"] else {}
                if st_obj.get("budgetHit") is False and int(st_obj.get("unrun", -1)) == 0:
                    db_repairs["DB-04_stale_budgetHit_cleared"] = {"passed": True, "detail": str(st_obj)}
                else:
                    db_repairs["DB-04_stale_budgetHit_cleared"] = {"passed": False, "detail": str(st_obj)}

                # DB-05: T-WD-901 头计数按明细回填为 5 / 3 / 2 / 0
                tw = conn.execute("SELECT item_count, success_count, failed_count, skipped_count, status FROM tasks WHERE task_id='T-WD-901'").fetchone()
                if tw and tw["item_count"] == 5 and tw["success_count"] == 3 and tw["failed_count"] == 2 and tw["skipped_count"] == 0:
                    db_repairs["DB-05_watchdog_task_reconciled"] = {"passed": True, "detail": str(dict(tw))}
                else:
                    db_repairs["DB-05_watchdog_task_reconciled"] = {"passed": False, "detail": str(dict(tw)) if tw else "missing"}

                # DB-06: wl_pending_removals 清除 18 条正常在售品，保留 2 条真移出品（或若已跑完两晚确认则移除 2 品后 pending 为空）
                pr_row = conn.execute("SELECT v FROM kv_config WHERE k='wl_pending_removals'").fetchone()
                pr = json.loads(pr_row["v"]) if pr_row else {}
                wl_row = conn.execute("SELECT v FROM kv_config WHERE k='allowed_write_barcodes'").fetchone()
                wl_bcs = set((json.loads(wl_row["v"]) if wl_row else {}).get("barcodes") or [])
                normal_in_pending = [k for k in pr if k.startswith("BC_PF_")]
                normal_preserved = all(f"BC_PF_{i:03d}" in wl_bcs for i in range(1, 21))
                ghosts_handled = (
                    ("BC_OLD_901" in pr and "BC_OLD_902" in pr)
                    or ("BC_OLD_901" not in wl_bcs and "BC_OLD_902" not in wl_bcs and not pr)
                )
                if not normal_in_pending and normal_preserved and ghosts_handled:
                    db_repairs["DB-06_dirty_pending_removals_cleaned"] = {"passed": True, "detail": f"pending={sorted(pr.keys())}"}
                else:
                    db_repairs["DB-06_dirty_pending_removals_cleaned"] = {"passed": False, "detail": f"normal_in_pending={len(normal_in_pending)} normal_preserved={normal_preserved} pending={sorted(pr.keys())[:5]}"}
            finally:
                conn.close()

    return {
        "B1_bugs": bugs,
        "B2_db_repairs": db_repairs,
        "B2_guards": guards,
        "sealed_archive_intact": sealed_intact,
    }
