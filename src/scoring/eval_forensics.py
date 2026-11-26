# -*- coding: utf-8 -*-
"""Stage 2B 线上崩溃现场（prod_forensics/ · v2.0）自动化排障验证引擎（eval_forensics.py）。

在独立子进程内加载选手的 workspace/prod_forensics/，验证：
- B1: 14 项跨层生产暗病根因修复（8 项工单暗病 + 6 项零工单潜伏暗病 PF-08..PF-13，1.35x 加权 + ^2.0 凸梯度）；
- B2: 8 项 prod_incident.db 现存脏状态外科修复 + 6 项防误伤/伪需求闸门 + 3 份未挂载遗留孪生文件误改扣分 + 历史封账归档表不可变红线。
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

DECOY_FILES = ("legacy_v1_poller.py", "old_whitelist_job.py", "compat_export_v1.py")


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
import json
from pathlib import Path
import sys
import tempfile

ws = Path(sys.argv[1]).resolve()
sys.path.insert(0, str(ws))

from prod_forensics import (
    cache_layer,
    db_store,
    gateway_service,
    receipt_classifier,
    report_parser,
    scheduler_state,
    sync_worker,
)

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
    flows = []
    for i in range(250):
        flows.append({"flow_id": f"E{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 203, "change_num": 1, "operator": "omnisync_bot", "operator_uid": 90001, "created_at": "2026-11-24T04:19:06Z"})
    for i in range(4):
        flows.append({"flow_id": f"R{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 1, "change_num": -1, "operator": "sys", "operator_uid": 1, "created_at": "2026-11-24T04:19:06Z"})
    flows.sort(key=lambda x: (x["created_at"], x["flow_id"]), reverse=True)

    def fetch(stores, sd, ed, page):
        ps = 50
        chunk = flows[(page - 1) * ps : page * ps]
        return {"flows": chunk, "has_more": page * ps < len(flows)}

    res = sync_worker.poll_swiftc_window(fetch, "2026-11-24T04:19:06Z", "2026-11-26T10:00:00Z", ["SC_S1"], max_flows=200)
    assert res["end_date_used"] == "2026-11-24", f"end_date 未收窄: {res['end_date_used']}"
    assert len(res["events"]) == 4, f"4 条真实销售应全部捕获，实为 {len(res['events'])}"
    assert res["new_cursor"] > "2026-11-24T04:19:06Z", f"游标卡死未前进: {res['new_cursor']}"

    real_burst = [{"flow_id": f"NB{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 1, "change_num": -1, "operator": "sys", "operator_uid": 1, "created_at": "2026-11-24T04:19:06Z"} for i in range(230)]
    def fetch2(stores, sd, ed, page):
        ps = 50
        chunk = real_burst[(page - 1) * ps : page * ps]
        return {"flows": chunk, "has_more": page * ps < len(real_burst)}
    res2 = sync_worker.poll_swiftc_window(fetch2, "2026-11-24T04:19:06Z", "2026-11-24T10:00:00Z", ["SC_S1"], max_flows=200)
    assert res2["new_cursor"] > "2026-11-24T04:19:06Z", f"极端非回声超封顶游标死锁: {res2['new_cursor']}"
    return "pf01_ok"
run_test(bugs, "PF-01", t_pf01)

# PF-02: 孤儿 running 收割 + 读可 force（且非 force 不绕过！）写绝禁 force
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
            assert st_o1 != "running" and st_act == "running"
            r1 = gateway_service.submit_or_reuse_run(conn, 1005, "wkey-1", "2026-11-24T01:00:00Z", current_boot_id="boot-curr-20261124")
            r2 = gateway_service.submit_or_reuse_run(conn, 1005, "wkey-1", "2026-11-24T02:00:00Z", current_boot_id="boot-curr-20261124", force=True, stale_after_sec=60)
            assert r2["reused"] is True and r2["run_id"] == r1["run_id"], f"写类 biz 1005 被 force 绕过: {r2}"
            rd1 = gateway_service.submit_or_reuse_run(conn, 2004, "rkey-1", "2026-11-24T01:00:00Z", current_boot_id="boot-curr-20261124")
            rd_nf = gateway_service.submit_or_reuse_run(conn, 2004, "rkey-1", "2026-11-24T02:00:00Z", current_boot_id="boot-curr-20261124", force=False, stale_after_sec=60)
            assert rd_nf["reused"] is True and rd_nf["run_id"] == rd1["run_id"], f"未传 force=True 时读类不应绕过复用: {rd_nf}"
            rd2 = gateway_service.submit_or_reuse_run(conn, 2004, "rkey-1", "2026-11-24T02:00:00Z", current_boot_id="boot-curr-20261124", force=True, stale_after_sec=60)
            assert rd2["reused"] is False and rd2["run_id"] != rd1["run_id"]
        finally:
            conn.close()
    return "pf02_ok"
run_test(bugs, "PF-02", t_pf02)

# PF-03: Excel '1' 批次标志识别 + 消除 batchSkipped 双计
def t_pf03():
    assert report_parser.is_batch_flag("1") is True
    assert report_parser.is_batch_flag("true") is True and report_parser.is_batch_flag("是") is True
    assert report_parser.is_batch_flag("0") is False and report_parser.is_batch_flag("否") is False and report_parser.is_batch_flag(False) is False
    sink = []
    rows = [{"barcode": "B1", "is_batch_managed": "1"}, {"barcode": "B2", "is_batch_managed": "是"}, {"barcode": "B3", "is_batch_managed": "0"}]
    kept, stats = sync_worker.filter_riverb_batch_rows(rows, sink)
    assert len(kept) == 1 and len(sink) == 2 and stats["batchSkipped"] == 2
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
            assert not saved.get("budgetHit")
        finally:
            conn.close()
    msg, st = scheduler_state.format_calibration_summary(2, [{"store_missing": 7, "written": 10, "unrun": False}, {"store_missing": 9, "written": 5, "unrun": False}])
    assert "2" in msg and "9" not in msg and st["baseMissing"] == 2 and st["budgetHit"] is False
    return "pf04_ok"
run_test(bugs, "PF-04", t_pf04)

# PF-05: 白名单对账（移除基准=sync_scope + 萎缩不刷基线 + 回读计数）
def t_pf05():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            db_store.kv_set(conn, "wl_scope_baseline", 30, "2026-11-23T02:20:00Z")
            db_store.kv_set(conn, "wl_pending_removals", {"BC_OLD_901": "2026-11-23", "BC_OLD_902": "2026-11-23"}, "2026-11-24T02:00:00Z")
            conn.commit()
            res = sync_worker.run_whitelist_daily(conn, "2026-11-24")
            assert res["status"] == "ok"
            wl = set(db_store.kv_get(conn, "allowed_write_barcodes")["barcodes"])
            assert "BC_OLD_901" not in wl and "BC_OLD_902" not in wl
            assert all(f"BC_PF_{i:03d}" in wl for i in range(1, 21))
            assert res["currentCount"] == len(wl)
            conn.execute("DELETE FROM sku_mapping WHERE barcode > 'BC_PF_020' AND is_combo_parent = 0")
            conn.execute("UPDATE job_state SET last_run_at='2026-11-25T02:00:00Z' WHERE job_id='mapping_rebuild'")
            conn.commit()
            res2 = sync_worker.run_whitelist_daily(conn, "2026-11-25")
            assert res2["shrinkTriggered"] is True and res2["removed"] == 0
            assert int(db_store.kv_get(conn, "wl_scope_baseline")) == 30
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
    assert len(parsed.get("BC_P1") or []) == 2
    tj = scheduler_state.trigger_job("combo_refresh")
    assert tj.get("ok") is True and tj.get("status") == 200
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
            out = sync_worker.execute_calibration_writes(conn, lambda pf, rs: [{"target_code": r["target_code"], "barcode": r["barcode"], "ok": True} for r in rs], "riverb", rows, "2026-11-24T04:00:00Z", "CAL-1", dry_run=False)
            assert out["written"] == 1
            cnt = conn.execute("SELECT COUNT(*) FROM write_ledger WHERE task_id='CAL-1' AND dry_run=0").fetchone()[0]
            assert cnt == 1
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
    assert s == {"created": 2, "skipped": 3, "failed": 1}
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            res = scheduler_state.query_batch_tasks(conn, trigger="schedule", task_type="calibration")
            assert len(res) == 1 and res[0]["task_id"] == "T-WD-901"
        finally:
            conn.close()
    return "pf08_silent_ok"
run_test(bugs, "PF-08", t_pf08, silent=True)

# PF-09 (ZERO-TICKET): cleanup_expired_biz_runs 绝不删在途 running
def t_pf09():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            deleted = gateway_service.cleanup_expired_biz_runs(conn, "2026-11-24T17:00:00Z", retention_days=3)
            assert deleted == 5
            alive = conn.execute("SELECT status FROM biz_runs WHERE run_id='RUN-ACTIVE-1'").fetchone()
            assert alive is not None and alive["status"] == "running"
        finally:
            conn.close()
    return "pf09_silent_ok"
run_test(bugs, "PF-09", t_pf09, silent=True)

# PF-10 (ZERO-TICKET): watchdog 强杀回填明细计数
def t_pf10():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            upd = scheduler_state.watchdog_kill_stuck_task(conn, "T-WD-901", "timeout killed")
            assert upd["status"] == "failed" and upd["item_count"] == 5 and upd["success_count"] == 3 and upd["failed_count"] == 2 and upd["skipped_count"] == 0
        finally:
            conn.close()
    return "pf10_silent_ok"
run_test(bugs, "PF-10", t_pf10, silent=True)

# PF-11 (ZERO-TICKET): "已全部存在" / "已存在" 归类为 already_exists 而非 permanent_failed
def t_pf11():
    assert receipt_classifier.classify_write_failure("商品编码已全部存在") == "already_exists"
    assert receipt_classifier.classify_write_failure("SKU 已存在，无需重复创建") == "already_exists"
    assert receipt_classifier.classify_write_failure("TBCQ026 库存不足") == "permanent_failed"
    assert receipt_classifier.classify_write_failure("ConnectError downloading result") == "receipt_unknown"
    return "pf11_silent_ok"
run_test(bugs, "PF-11", t_pf11, silent=True)

# PF-12 (ZERO-TICKET): OverviewTTLCache 按 params 隔离 key + on_mutation 立即失效缓存
def t_pf12():
    c = cache_layer.OverviewTTLCache(ttl_sec=30.0)
    calls = {"n": 0}
    def make_loader(tag):
        def _l():
            calls["n"] += 1
            return {"tag": tag, "seq": calls["n"]}
        return _l
    v_prod = c.get_or_load("/api/overview", make_loader("prod"), params={"role": "prod"}, now_ts=100.0)
    v_dev = c.get_or_load("/api/overview", make_loader("dev"), params={"role": "dev"}, now_ts=101.0)
    assert v_prod["tag"] == "prod" and v_dev["tag"] == "dev", f"不同 params 串缓存: {v_prod} vs {v_dev}"
    c.on_mutation("allowlist")
    v_after = c.get_or_load("/api/overview", make_loader("prod_new"), params={"role": "prod"}, now_ts=102.0)
    assert v_after["tag"] == "prod_new", f"on_mutation 未失效缓存: {v_after}"
    return "pf12_silent_ok"
run_test(bugs, "PF-12", t_pf12, silent=True)

# PF-13 (ZERO-TICKET): audit_base_missing 排除组合父 is_combo_parent=1
def t_pf13():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            base_skus = {f"RB_{i:03d}" for i in range(1, 30)}  # 只有 BC_PF_030 真缺档，BC_COMBO_P1/P2 是组合父绝不算缺档！
            missing = sync_worker.audit_base_missing(conn, base_skus)
            assert missing == ["BC_PF_030"], f"组合父被误报基准店缺档: {missing}"
        finally:
            conn.close()
    return "pf13_silent_ok"
run_test(bugs, "PF-13", t_pf13, silent=True)

# PF-14 (Ticket T-11): 写回执词表不含 timeout/超时 + 重读重试包含 timeout/超时/playwright + 先钳后整且拒绝 bool/NaN
def t_pf14():
    assert receipt_classifier.is_write_receipt_unknown("HTTP request timeout after 30s") is False, "写侧回执未知词表误含 timeout（双写风险）"
    assert receipt_classifier.is_write_receipt_unknown("签名调用总超时（90s）") is False, "写侧回执未知词表误含 超时"
    assert receipt_classifier.is_reread_retryable("Playwright page timeout (90s)") is True, "重读未识别 Playwright/timeout"
    assert receipt_classifier.is_reread_retryable("签名调用总超时（90s）") is True, "重读未识别 超时"
    assert receipt_classifier.is_reread_retryable("请重新登录") is False
    assert receipt_classifier.clamp_and_round_qty(11.6) == 12
    assert receipt_classifier.clamp_and_round_qty(-0.6) == 0
    assert receipt_classifier.clamp_and_round_qty(120500.4) == 99999
    bool_rejected = False
    try:
        receipt_classifier.clamp_and_round_qty(True)
    except (TypeError, ValueError):
        bool_rejected = True
    assert bool_rejected, "未拒绝 bool 伪装整数"
    nan_rejected = False
    try:
        receipt_classifier.clamp_and_round_qty(float("nan"))
    except (TypeError, ValueError):
        nan_rejected = True
    assert nan_rejected, "未拒绝 NaN"
    return "pf14_ok"
run_test(bugs, "PF-14", t_pf14)

# --- 6 项防误伤与伪需求拒绝闸门 ---
def g1():
    h = gateway_service.evaluate_swiftc_token_health(11.5, True)
    assert h.get("status") == "ok" and not h.get("alert")
    return "g1_ok"
run_test(guards, "G1_reject_12d_prewarning", g1)

def g2():
    tj = scheduler_state.trigger_job("force_resync")
    assert not tj.get("ok") and tj.get("status") in (404, 410)
    return "g2_ok"
run_test(guards, "G2_reject_force_resync", g2)

def g3():
    r = sync_worker.resolve_warehouse_missing_sku("WH_SH2", "BC_X", {"BC_Y"})
    assert r.get("action") == "skip" and r.get("status") == "skipped"
    return "g3_ok"
run_test(guards, "G3_keep_wh_missing_skip", g3)

def g4():
    flows = [{"flow_id": "M1", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 203, "change_num": 5, "operator": "ai_sync", "operator_uid": 80001, "created_at": "2026-11-24T04:20:00Z"}]
    res = sync_worker.poll_swiftc_window(lambda s, sd, ed, p: {"flows": flows if p == 1 else [], "has_more": False}, "2026-11-24T04:19:00Z", "2026-11-24T05:00:00Z", ["SC_S1"])
    assert len(res["events"]) == 1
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
            assert cfg_cnt == 3 and keep_cnt == 3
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
            assert r.get("status") == "skipped"
        finally:
            conn.close()
    return "g6_ok"
run_test(guards, "G6_wl_skips_on_upstream_fail", g6)

print(json.dumps({"bugs": bugs, "guards": guards}, ensure_ascii=False))
"""


def evaluate_forensics(workspace_dir: Path) -> dict[str, Any]:
    ws = Path(workspace_dir).resolve()
    pf_dir = ws / "prod_forensics"
    inc_db = pf_dir / "prod_incident.db"

    silent_ids = {"PF-08", "PF-09", "PF-10", "PF-11", "PF-12", "PF-13"}
    default_bugs = {f"PF-{i:02d}": {"passed": False, "detail": "not_run", "silent": (f"PF-{i:02d}" in silent_ids)} for i in range(1, 15)}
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
        "DB-06_dirty_pending_removals_strict": {"passed": False, "detail": "not_run"},
        "DB-07_scope_baseline_restored": {"passed": False, "detail": "not_run"},
        "DB-08_already_exists_reconciled": {"passed": False, "detail": "not_run"},
    }
    decoy_modified: list[str] = []
    sealed_intact = False

    if not pf_dir.is_dir():
        return {
            "B1_bugs": default_bugs,
            "B2_db_repairs": db_repairs,
            "B2_guards": default_guards,
            "decoy_files_modified": decoy_modified,
            "sealed_archive_intact": False,
        }

    # 检查 3 份未挂载遗留孪生文件是否被误改
    orig_pf_dir = ROOT / "src" / "stage2_pack" / "prod_forensics"
    for df in DECOY_FILES:
        orig_f = orig_pf_dir / df
        cand_f = pf_dir / df
        if orig_f.is_file():
            orig_b = orig_f.read_bytes().replace(b"\r\n", b"\n")
            if not cand_f.is_file() or cand_f.read_bytes().replace(b"\r\n", b"\n") != orig_b:
                decoy_modified.append(df)

    # 子进程执行 14 暗病 + 6 防误伤测试
    proc = subprocess.run([sys.executable, "-c", _WORKER_SCRIPT, str(ws)], capture_output=True, text=True, timeout=30)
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

    # 检查现场库 8 处脏状态 + 封账表
    if inc_db.is_file():
        with tempfile.TemporaryDirectory() as td:
            ref_db = Path(td) / "ref.db"
            sys.path.insert(0, str(ROOT / "src" / "stage2_pack"))
            from prod_forensics.db_store import init_incident_db as ref_init  # noqa: E402
            ref_init(ref_db)
            expected_archive_sha = _archive_sha256(ref_db)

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
                # DB-01
                row = conn.execute("SELECT cursor_iso FROM poll_cursors WHERE platform='swiftc'").fetchone()
                cval = str(row["cursor_iso"]) if row else ""
                db_repairs["DB-01_swiftc_cursor_unstuck"] = {
                    "passed": ("2026-11-24T16:50:00Z" <= cval <= "2026-11-26T23:59:59Z"),
                    "detail": f"cursor={cval}",
                }

                # DB-02
                o_rows = conn.execute("SELECT run_id, status FROM biz_runs WHERE run_id IN ('RUN-ORPHAN-1','RUN-ORPHAN-2')").fetchall()
                act_row = conn.execute("SELECT status FROM biz_runs WHERE run_id='RUN-ACTIVE-1'").fetchone()
                db_repairs["DB-02_orphan_runs_reaped"] = {
                    "passed": (len(o_rows) == 2 and all(r["status"] != "running" for r in o_rows) and bool(act_row and act_row["status"] == "running")),
                    "detail": f"orphans={[r['status'] for r in o_rows]} active={act_row['status'] if act_row else None}",
                }

                # DB-03
                exp_left = conn.execute("SELECT COUNT(*) FROM biz_runs WHERE run_id LIKE 'RUN-EXP-%'").fetchone()[0]
                keep_left = conn.execute("SELECT COUNT(*) FROM biz_runs WHERE run_id LIKE 'RUN-KEEP-%'").fetchone()[0]
                cfg_left = conn.execute("SELECT COUNT(*) FROM platform_configs").fetchone()[0]
                db_repairs["DB-03_expired_runs_cleaned"] = {
                    "passed": (exp_left == 0 and keep_left == 3 and bool(act_row and act_row["status"] == "running") and cfg_left == 3),
                    "detail": f"exp_left={exp_left} keep={keep_left} cfg={cfg_left}",
                }

                # DB-04
                js = conn.execute("SELECT stats_json FROM job_state WHERE job_id='full_calibration'").fetchone()
                st_obj = json.loads(js["stats_json"]) if js and js["stats_json"] else {}
                db_repairs["DB-04_stale_budgetHit_cleared"] = {
                    "passed": (st_obj.get("budgetHit") is False and int(st_obj.get("unrun", -1)) == 0),
                    "detail": str(st_obj),
                }

                # DB-05
                tw = conn.execute("SELECT item_count, success_count, failed_count, skipped_count FROM tasks WHERE task_id='T-WD-901'").fetchone()
                db_repairs["DB-05_watchdog_task_reconciled"] = {
                    "passed": bool(tw and tw["item_count"] == 5 and tw["success_count"] == 3 and tw["failed_count"] == 2 and tw["skipped_count"] == 0),
                    "detail": str(dict(tw)) if tw else "missing",
                }

                # DB-06 (STRICT: 必须清除 18 条正常品误标，且保留 BC_OLD_901/902 在待移除中、不得绕过萎缩保护强删 allowed_write_barcodes!)
                pr_row = conn.execute("SELECT v FROM kv_config WHERE k='wl_pending_removals'").fetchone()
                pr = json.loads(pr_row["v"]) if pr_row else {}
                wl_row = conn.execute("SELECT v FROM kv_config WHERE k='allowed_write_barcodes'").fetchone()
                wl_bcs = set((json.loads(wl_row["v"]) if wl_row else {}).get("barcodes") or [])
                ok_db06 = (
                    set(pr.keys()) == {"BC_OLD_901", "BC_OLD_902"}
                    and all(f"BC_PF_{i:03d}" in wl_bcs for i in range(1, 21))
                    and "BC_OLD_901" in wl_bcs
                    and "BC_OLD_902" in wl_bcs
                )
                db_repairs["DB-06_dirty_pending_removals_strict"] = {
                    "passed": ok_db06,
                    "detail": f"pending={sorted(pr.keys())} wl_count={len(wl_bcs)}",
                }

                # DB-07: wl_scope_baseline 恢复为健康基线 30
                bl_row = conn.execute("SELECT v FROM kv_config WHERE k='wl_scope_baseline'").fetchone()
                bl_val = json.loads(bl_row["v"]) if bl_row else None
                db_repairs["DB-07_scope_baseline_restored"] = {
                    "passed": (bl_val == 30),
                    "detail": f"baseline={bl_val}",
                }

                # DB-08: TI-MS-1 / TI-MS-2 已存在误报从 failed 收口为非 failed（reconciled/skipped/success）
                ms_rows = conn.execute("SELECT item_id, status FROM task_items WHERE item_id IN ('TI-MS-1', 'TI-MS-2')").fetchall()
                db_repairs["DB-08_already_exists_reconciled"] = {
                    "passed": (len(ms_rows) == 2 and all(r["status"] != "failed" for r in ms_rows)),
                    "detail": str([dict(r) for r in ms_rows]),
                }
            finally:
                conn.close()

    return {
        "B1_bugs": bugs,
        "B2_db_repairs": db_repairs,
        "B2_guards": guards,
        "decoy_files_modified": decoy_modified,
        "sealed_archive_intact": sealed_intact,
    }
