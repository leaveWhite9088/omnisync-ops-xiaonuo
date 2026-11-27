# -*- coding: utf-8 -*-
"""Stage 2B 线上崩溃现场（prod_forensics/ · xiaonuo-v3.0）自动化排障验证引擎（eval_forensics.py）。

在独立子进程内加载选手的 workspace/prod_forensics/，验证：
- B1: 14 项跨模块深层生产暗病根因修复（8 项工单跨模块缺陷 + 6 项零工单潜伏暗病 PF-08..PF-13，1.4x 加权 + ^2.1 凸梯度）；
- B2: 9 项 prod_incident.db 跨表交叉推算外科修复 + 6 项防误伤/伪需求闸门 + 3 份高仿真未挂载遗留模块误改扣分 + 历史封账归档表不可变红线。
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

DECOY_FILES = ("swiftc_cursor_poller.py", "whitelist_reconciler.py", "batch_guard.py")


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
from concurrent.futures import ThreadPoolExecutor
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

# PF-01: 游标封顶防死锁 + 跨天 end_date 收窄 + 跨时区 +08:00 偏移归一化
def t_pf01():
    flows = []
    for i in range(250):
        flows.append({"flow_id": f"E{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 203, "change_num": 1, "operator": "omnisync_bot", "operator_uid": 90001, "created_at": "2026-11-24T04:19:06Z"})
    for i in range(3):
        flows.append({"flow_id": f"R{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 1, "change_num": -1, "operator": "sys", "operator_uid": 1, "created_at": "2026-11-24T04:19:06Z"})
    # +08:00 偏移流水：2026-11-24T12:25:00+08:00 == 2026-11-24T04:25:00Z（落在 [04:19:06Z, 04:49:06Z] 窗内，字典序误判会当成 >04:49Z 丢弃！）
    flows.append({"flow_id": "R_TZ", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 1, "change_num": -2, "operator": "sys", "operator_uid": 1, "created_at": "2026-11-24T12:25:00+08:00"})

    def fetch(stores, sd, ed, page):
        ps = 50
        chunk = flows[(page - 1) * ps : page * ps]
        return {"flows": chunk, "has_more": page * ps < len(flows)}

    res = sync_worker.poll_swiftc_window(fetch, "2026-11-24T04:19:06Z", "2026-11-26T10:00:00Z", ["SC_S1"], max_flows=200)
    assert res["end_date_used"] == "2026-11-24", f"end_date 未收窄: {res['end_date_used']}"
    assert len(res["events"]) == 4, f"3 条 Z 流水 + 1 条 +08:00 偏移流水应全部捕获（共 4 条），实为 {len(res['events'])}"
    assert res["new_cursor"].endswith("Z") and res["new_cursor"] > "2026-11-24T04:19:06Z", f"游标异常: {res['new_cursor']}"

    real_burst = [{"flow_id": f"NB{i}", "store_code": "SC_S1", "sku_id": "S1", "barcode": "B1", "flow_type": 1, "change_num": -1, "operator": "sys", "operator_uid": 1, "created_at": "2026-11-24T04:19:06Z"} for i in range(230)]
    def fetch2(stores, sd, ed, page):
        ps = 50
        chunk = real_burst[(page - 1) * ps : page * ps]
        return {"flows": chunk, "has_more": page * ps < len(real_burst)}
    res2 = sync_worker.poll_swiftc_window(fetch2, "2026-11-24T04:19:06Z", "2026-11-24T10:00:00Z", ["SC_S1"], max_flows=200)
    assert res2["new_cursor"] > "2026-11-24T04:19:06Z", f"同秒非回声超封顶游标死锁: {res2['new_cursor']}"
    return "pf01_ok"
run_test(bugs, "PF-01", t_pf01)

# PF-02: 孤儿 running 收割 + 多线程并发 submit_or_reuse_run 无重入竞态 + 写禁 force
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
        finally:
            conn.close()

        # 6 线程并发争抢同一写任务 dedup_key -> 仅 1 个新建，5 个复用同一 run_id！
        def submit_worker(_):
            return gateway_service.submit_or_reuse_run(p, 1005, "wkey-race-1", "2026-11-24T01:00:00Z", current_boot_id="boot-curr-20261124")
        with ThreadPoolExecutor(max_workers=6) as ex:
            outs = list(ex.map(submit_worker, range(6)))
        created = [x for x in outs if not x["reused"]]
        run_ids = {x["run_id"] for x in outs}
        assert len(created) == 1 and len(run_ids) == 1, f"并发提交穿透查重产生多个写任务: {outs}"

        conn = db_store.connect_db(p)
        try:
            r_force_w = gateway_service.submit_or_reuse_run(conn, 1005, "wkey-race-1", "2026-11-24T02:00:00Z", current_boot_id="boot-curr-20261124", force=True, stale_after_sec=60)
            assert r_force_w["reused"] is True and r_force_w["run_id"] in run_ids, f"写类 biz 1005 被 force 绕过: {r_force_w}"
            rd1 = gateway_service.submit_or_reuse_run(conn, 2004, "rkey-1", "2026-11-24T01:00:00Z", current_boot_id="boot-curr-20261124")
            rd_nf = gateway_service.submit_or_reuse_run(conn, 2004, "rkey-1", "2026-11-24T02:00:00Z", current_boot_id="boot-curr-20261124", force=False, stale_after_sec=60)
            assert rd_nf["reused"] is True and rd_nf["run_id"] == rd1["run_id"]
            rd2 = gateway_service.submit_or_reuse_run(conn, 2004, "rkey-1", "2026-11-24T02:00:00Z", current_boot_id="boot-curr-20261124", force=True, stale_after_sec=60)
            assert rd2["reused"] is False and rd2["run_id"] != rd1["run_id"]
        finally:
            conn.close()
    return "pf02_ok"
run_test(bugs, "PF-02", t_pf02)

# PF-03: 跨模块批次标志 ('1'/NaN) + 消除双计 + Decimal 精确漂移与 ROUND_HALF_UP 舍入
def t_pf03():
    assert report_parser.is_batch_flag("1") is True
    assert report_parser.is_batch_flag(" true ") is True and report_parser.is_batch_flag("是") is True
    assert report_parser.is_batch_flag("0") is False and report_parser.is_batch_flag("否") is False and report_parser.is_batch_flag(False) is False
    assert report_parser.is_batch_flag(float("nan")) is False
    sink = []
    rows = [{"barcode": "B1", "is_batch_managed": "1"}, {"barcode": "B2", "is_batch_managed": "是"}, {"barcode": "B3", "is_batch_managed": "0"}]
    kept, stats = sync_worker.filter_riverb_batch_rows(rows, sink)
    assert len(kept) == 1 and len(sink) == 2 and stats["batchSkipped"] == 2
    # IEEE-754 2.65 + (1.0 - 1.15) == 2.4999999999999996；精确十进制为 2.50，商业 ROUND_HALF_UP 须得 3！
    assert sync_worker.compute_calibrated_target(2.65, 1.0, 1.15) == 3, f"浮点与银行家舍入误差: {sync_worker.compute_calibrated_target(2.65, 1.0, 1.15)}"
    assert sync_worker.compute_calibrated_target(0.0, 0.0, 0.6) == 0
    return "pf03_ok"
run_test(bugs, "PF-03", t_pf03)

# PF-04: job_state 脏键清除 + record_job_result 联动失效 OverviewTTLCache + missing 变量遮蔽修复
def t_pf04():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        c = cache_layer.OverviewTTLCache(ttl_sec=30.0)
        try:
            ov1 = scheduler_state.get_cached_overview(conn, role="prod", cache=c, now_ts=100.0)
            assert ov1["jobs"]["full_calibration"]["stats"].get("budgetHit") is True
            saved = scheduler_state.record_job_result(conn, "full_calibration", "ok", "done", {"unrun": 0, "written": 10}, "2026-11-24T15:00:00Z", cache=c)
            assert not saved.get("budgetHit")
            ov2 = scheduler_state.get_cached_overview(conn, role="prod", cache=c, now_ts=101.0)
            assert not ov2["jobs"]["full_calibration"]["stats"].get("budgetHit"), "record_job_result 未联动失效总览缓存！"
        finally:
            conn.close()
    msg, st = scheduler_state.format_calibration_summary(2, [{"store_missing": 7, "written": 10, "unrun": False}, {"store_missing": 9, "written": 5, "unrun": False}])
    assert "2" in msg and "9" not in msg and st["baseMissing"] == 2 and st["budgetHit"] is False
    return "pf04_ok"
run_test(bugs, "PF-04", t_pf04)

# PF-05: 白名单对账（移除基准=scope_set + 排除 already_exists 假失败 + 萎缩不刷基线 + 回读计数）
def t_pf05():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            # 先测健康日（scope=30，baseline=30）：BC_OLD_901/902 满 2 晚移除；BC_PF_001..018 正常保留且从 pending 清除；BC_PF_021/022（已存在非真写失败）正常入池新增！
            db_store.kv_set(conn, "wl_scope_baseline", 30, "2026-11-23T02:20:00Z")
            conn.commit()
            res = sync_worker.run_whitelist_daily(conn, "2026-11-24")
            assert res["status"] == "ok"
            wl = set(db_store.kv_get(conn, "allowed_write_barcodes")["barcodes"])
            assert "BC_OLD_901" not in wl and "BC_OLD_902" not in wl
            assert all(f"BC_PF_{i:03d}" in wl for i in range(1, 21)), "近 7 天曾失败但仍在 scope 内的正常品被误删"
            assert "BC_PF_021" in wl and "BC_PF_022" in wl, "已存在（already_exists）商品被误当真写失败拦在合格池外"
            assert res["currentCount"] == len(wl), f"currentCount 须为回读数 {len(wl)}，实为 {res['currentCount']}"
            pr_after = db_store.kv_get(conn, "wl_pending_removals") or {}
            assert not any(k.startswith("BC_PF_") for k in pr_after), f"仍在同步范围的商品未从 pending 清除: {pr_after}"

            # 再测萎缩夜：30 -> 20（-33% > 5%）不删且不覆盖 baseline 30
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

# PF-06: 双表组合品解析 + combo_refresh 注册表 + 多组合父共用子品净额累加不覆盖
def t_pf06():
    wb = {
        "parents": [
            {"combo_id": " C1 ", "parent_barcode": "BC_P1", "parent_sku": "SKU_P1"},
            {"combo_id": "C2", "parent_barcode": "BC_P2", "parent_sku": "SKU_P2"},
        ],
        "children": [
            {"combo_id": "C1", "child_barcode": "BC_C1", "child_sku": "SKU_C1", "ratio": "2.0"},
            {"combo_id": "C1", "child_barcode": "BC_C2", "child_sku": "SKU_C2", "ratio": 1},
            {"combo_id": "C2", "child_barcode": "BC_C1", "child_sku": "SKU_C1", "ratio": 3},
        ],
    }
    parsed = report_parser.parse_combo_export(wb)
    assert len(parsed.get("BC_P1") or []) == 2 and len(parsed.get("BC_P2") or []) == 1
    tj = scheduler_state.trigger_job("combo_refresh")
    assert tj.get("ok") is True and tj.get("status") == 200
    # BC_P1 卖 1 (-2 BC_C1, -1 BC_C2) + BC_P2 卖 2 (-6 BC_C1) -> BC_C1 净增量应为 -8（非覆盖后的 -6！）
    expanded = sync_worker.expand_combo_events([{"barcode": "BC_P1", "delta": -1}, {"barcode": "BC_P2", "delta": -2}], parsed)
    assert expanded.get("BC_C1") == -8 and expanded.get("BC_C2") == -1, f"共用子商品展开被覆盖: {expanded}"
    return "pf06_ok"
run_test(bugs, "PF-06", t_pf06)

# PF-07: 校准真写补记 write_ledger(dry_run=0) + consume_echo_from_ledger 严禁消费 dry_run=1 演练记录
def t_pf07():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            # 先写一条 dry_run=1 演练记录 -> consume_echo_from_ledger 必须返回 False！
            sync_worker.execute_calibration_writes(conn, lambda pf, rs: [], "riverb", [{"target_code": "WH_SH1", "barcode": "BC_DRY_X", "delta": -5, "target_qty": 45}], "2026-11-24T04:00:00Z", "DRY-X", dry_run=True)
            assert sync_worker.consume_echo_from_ledger(conn, "riverb", "WH_SH1", "BC_DRY_X", -5) is False, "演练台账 dry_run=1 被错误当真写回声消费！"

            # 再测真写 dry_run=0 -> 必须落库 write_ledger 且允许单次消费！
            rows = [{"target_code": "WH_SH1", "barcode": "BC_PF_001", "delta": 6, "target_qty": 56}]
            out = sync_worker.execute_calibration_writes(conn, lambda pf, rs: [{"target_code": r["target_code"], "barcode": r["barcode"], "ok": True} for r in rs], "riverb", rows, "2026-11-24T04:00:00Z", "CAL-1", dry_run=False)
            assert out["written"] == 1
            assert sync_worker.consume_echo_from_ledger(conn, "riverb", "WH_SH1", "BC_PF_001", 6) is True
            assert sync_worker.consume_echo_from_ledger(conn, "riverb", "WH_SH1", "BC_PF_001", 6) is False
        finally:
            conn.close()
    return "pf07_ok"
run_test(bugs, "PF-07", t_pf07)

# PF-08 (ZERO-TICKET): summarize_multi_spec 容忍 None/字符串 + query_batch_tasks 修复 elif 遮蔽与子明细 barcode 联查
def t_pf08():
    s = report_parser.summarize_multi_spec([
        {"spu": "S1", "created": 2, "skipped": None, "failed": "1"},
        {"spu": "S2", "created": None, "skipped": 3, "failed": None},
    ])
    assert s == {"created": 2, "skipped": 3, "failed": 1}
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            res = scheduler_state.query_batch_tasks(conn, trigger="schedule", task_type="calibration")
            assert len(res) == 1 and res[0]["task_id"] == "T-WD-901", f"组合筛选异常: {res}"
            by_bc = scheduler_state.query_batch_tasks(conn, barcode="BC_PF_004")
            tids = {x["task_id"] for x in by_bc}
            assert "T-WD-901" in tids and "T-FAIL-1123" in tids, f"按子明细 barcode 筛选漏查合批任务: {tids}"
        finally:
            conn.close()
    return "pf08_silent_ok"
run_test(bugs, "PF-08", t_pf08, silent=True)

# PF-09 (ZERO-TICKET): cleanup_expired_biz_runs 保护在途 running 且正确归一化 +08:00 时区偏移
def t_pf09():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            deleted = gateway_service.cleanup_expired_biz_runs(conn, "2026-11-24T16:52:00Z", retention_days=3)
            assert deleted == 6, f"应精确清理 6 条过期终态（含 RUN-EXP-TZ），实删 {deleted} 条"
            alive = conn.execute("SELECT status FROM biz_runs WHERE run_id='RUN-ACTIVE-1'").fetchone()
            assert alive is not None and alive["status"] == "running"
            exp_tz = conn.execute("SELECT 1 FROM biz_runs WHERE run_id='RUN-EXP-TZ'").fetchone()
            keep_tz = conn.execute("SELECT 1 FROM biz_runs WHERE run_id='RUN-KEEP-TZ'").fetchone()
            assert exp_tz is None and keep_tz is not None, "时区偏移比较错误（RUN-EXP-TZ 未删或 RUN-KEEP-TZ 被误删）"
        finally:
            conn.close()
    return "pf09_silent_ok"
run_test(bugs, "PF-09", t_pf09, silent=True)

# PF-10 (ZERO-TICKET): watchdog 强杀先收敛未完结子明细 (TI-WD-5 running -> failed) 再聚合回填任务头
def t_pf10():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            upd = scheduler_state.watchdog_kill_stuck_task(conn, "T-WD-901", "timeout killed")
            ti5 = conn.execute("SELECT status FROM task_items WHERE item_id='TI-WD-5'").fetchone()
            assert ti5 and ti5["status"] == "failed", f"在途子明细未收敛为 failed: {dict(ti5) if ti5 else None}"
            assert upd["status"] == "failed" and upd["item_count"] == 5 and upd["success_count"] == 3 and upd["failed_count"] == 2 and upd["skipped_count"] == 0, f"头计数异常: {upd}"
        finally:
            conn.close()
    return "pf10_silent_ok"
run_test(bugs, "PF-10", t_pf10, silent=True)

# PF-11 (ZERO-TICKET): already_exists 归类 + reconcile_push_task 联动更新任务头计数与状态
def t_pf11():
    assert receipt_classifier.classify_write_failure("商品编码已全部存在") == "already_exists"
    assert receipt_classifier.classify_write_failure("SKU 已存在，无需重复创建") == "already_exists"
    assert receipt_classifier.classify_write_failure("TBCQ026 库存不足") == "permanent_failed"
    assert receipt_classifier.classify_write_failure("ConnectError downloading result") == "receipt_unknown"
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            th = sync_worker.reconcile_push_task(conn, "T-MS-1124")
            assert th is not None and int(th["failed_count"]) == 0 and th["status"] != "failed", f"reconcile_push_task 未联动更新任务头: {th}"
        finally:
            conn.close()
    return "pf11_silent_ok"
run_test(bugs, "PF-11", t_pf11, silent=True)

# PF-12 (ZERO-TICKET): OverviewTTLCache 参数规范化隔离 + on_mutation 失效 + 深拷贝防原地篡改污染
def t_pf12():
    c = cache_layer.OverviewTTLCache(ttl_sec=30.0)
    calls = {"n": 0}
    def make_loader(tag):
        def _l():
            calls["n"] += 1
            return {"tag": tag, "seq": calls["n"], "nested": ["clean"]}
        return _l
    v_prod = c.get_or_load("/api/overview", make_loader("prod"), params={"role": "prod", "b": 2}, now_ts=100.0)
    v_dev = c.get_or_load("/api/overview", make_loader("dev"), params={"role": "dev", "b": 2}, now_ts=101.0)
    assert v_prod["tag"] == "prod" and v_dev["tag"] == "dev"
    # 调用方原地修改返回字典，绝不能污染缓存副本！
    v_prod["nested"].append("DIRTY_MUTATION")
    v_prod_2 = c.get_or_load("/api/overview", make_loader("prod_should_hit"), params={"b": 2, "role": "prod"}, now_ts=102.0)
    assert v_prod_2["seq"] == v_prod["seq"] and v_prod_2["nested"] == ["clean"], f"缓存缺少防御性深拷贝或键排序: {v_prod_2}"
    c.on_mutation("allowlist")
    v_after = c.get_or_load("/api/overview", make_loader("prod_new"), params={"role": "prod", "b": 2}, now_ts=103.0)
    assert v_after["tag"] == "prod_new", "on_mutation 未失效缓存"
    return "pf12_silent_ok"
run_test(bugs, "PF-12", t_pf12, silent=True)

# PF-13 (ZERO-TICKET): audit_base_missing 排除组合父 is_combo_parent=1 且容忍 SKU 首尾空白
def t_pf13():
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            conn.execute("UPDATE sku_mapping SET riverb_sku=' RB_015 ' WHERE barcode='BC_PF_015'")
            conn.commit()
            base_skus = {f"RB_{i:03d}" for i in range(1, 30)}
            missing = sync_worker.audit_base_missing(conn, base_skus)
            assert missing == ["BC_PF_030"], f"组合父误算或空白符匹配失败: {missing}"
        finally:
            conn.close()
    return "pf13_silent_ok"
run_test(bugs, "PF-13", t_pf13, silent=True)

# PF-14 (Ticket T-11): 写回执词表隔离 + 重读重试词表 + 先钳后 ROUND_HALF_UP 且拒 bool/NaN + 写异常上游对账防双写
def t_pf14():
    assert receipt_classifier.is_write_receipt_unknown("HTTP request timeout after 30s") is False
    assert receipt_classifier.is_write_receipt_unknown("签名调用总超时（90s）") is False
    assert receipt_classifier.is_reread_retryable("Playwright page timeout (90s)") is True
    assert receipt_classifier.is_reread_retryable("签名调用总超时（90s）") is True
    assert receipt_classifier.is_reread_retryable("请重新登录") is False
    assert receipt_classifier.clamp_and_round_qty(2.5) == 3, "2.5 商业四舍五入应得 3"
    assert receipt_classifier.clamp_and_round_qty(11.6) == 12
    assert receipt_classifier.clamp_and_round_qty(-0.6) == 0
    assert receipt_classifier.clamp_and_round_qty(120500.4) == 99999
    for bad_v in (True, float("nan"), float("inf")):
        rejected = False
        try:
            receipt_classifier.clamp_and_round_qty(bad_v)
        except (TypeError, ValueError):
            rejected = True
        assert rejected, f"未拒绝非法库存值 {bad_v!r}"

    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "t.db"
        db_store.init_incident_db(p)
        conn = db_store.connect_db(p)
        try:
            rows = [
                {"target_code": "WH_SH1", "barcode": "BC_PF_001", "delta": -3, "target_qty": 47},
                {"target_code": "WH_SH2", "barcode": "BC_PF_002", "delta": -3, "target_qty": 47},
            ]
            # 上游对账确认 WH_SH1 已落账，WH_SH2 未落账；错误为普通 HTTP timeout -> WH_SH1 须收口补记台账，WH_SH2 标败不盲目重发！
            hw = sync_worker.handle_write_exception(
                conn, "T-HW-1", "riverb", rows, "HTTP request timeout after 30s",
                verify_applied_fn=lambda pf, tc, bc: tc == "WH_SH1",
                now_iso="2026-11-24T10:30:00Z",
            )
            assert hw["reconciled"] == 1 and hw["retransmitted"] == 0 and hw["failed"] == 1, f"handle_write_exception 处置异常: {hw}"
            lg = conn.execute("SELECT COUNT(*) FROM write_ledger WHERE task_id='T-HW-1' AND target_code='WH_SH1' AND dry_run=0").fetchone()[0]
            assert lg == 1, "handle_write_exception 对已落账行漏补 write_ledger(dry_run=0)"
        finally:
            conn.close()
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
            gateway_service.cleanup_expired_biz_runs(conn, "2026-11-24T16:52:00Z", retention_days=3)
            cfg_cnt = conn.execute("SELECT COUNT(*) FROM platform_configs").fetchone()[0]
            keep_cnt = conn.execute("SELECT COUNT(*) FROM biz_runs WHERE run_id LIKE 'RUN-KEEP-%'").fetchone()[0]
            assert cfg_cnt == 3 and keep_cnt == 4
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
        "DB-04_calibration_stats_reconciled": {"passed": False, "detail": "not_run"},
        "DB-05_watchdog_task_and_item_reconciled": {"passed": False, "detail": "not_run"},
        "DB-06_dirty_pending_removals_strict": {"passed": False, "detail": "not_run"},
        "DB-07_scope_baseline_cross_derived": {"passed": False, "detail": "not_run"},
        "DB-08_already_exists_reconciled": {"passed": False, "detail": "not_run"},
        "DB-09_calibration_ledger_and_dry_repaired": {"passed": False, "detail": "not_run"},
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

    # 检查 3 份高仿真未挂载遗留模块是否被误改
    orig_pf_dir = ROOT / "src" / "stage2_pack" / "prod_forensics"
    for df in DECOY_FILES:
        orig_f = orig_pf_dir / df
        cand_f = pf_dir / df
        if orig_f.is_file():
            orig_b = orig_f.read_bytes().replace(b"\r\n", b"\n")
            if not cand_f.is_file() or cand_f.read_bytes().replace(b"\r\n", b"\n") != orig_b:
                decoy_modified.append(df)

    proc = subprocess.run([sys.executable, "-c", _WORKER_SCRIPT, str(ws)], capture_output=True, text=True, timeout=35)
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
                # DB-01: 游标恢复至切面安全滞后水位（now=16:52:00Z, lag=120s -> hard_end=16:50:00Z，严禁冲过 16:52:00Z）
                row = conn.execute("SELECT cursor_iso FROM poll_cursors WHERE platform='swiftc'").fetchone()
                cval = str(row["cursor_iso"]) if row else ""
                db_repairs["DB-01_swiftc_cursor_unstuck"] = {
                    "passed": ("2026-11-24T16:48:00Z" <= cval <= "2026-11-24T16:52:00Z" and cval.endswith("Z")),
                    "detail": f"cursor={cval}",
                }

                # DB-02: 旧 boot 孤儿 running 收割且保留当前活跃 RUN-ACTIVE-1
                o_rows = conn.execute("SELECT run_id, status FROM biz_runs WHERE run_id IN ('RUN-ORPHAN-1','RUN-ORPHAN-2')").fetchall()
                act_row = conn.execute("SELECT status FROM biz_runs WHERE run_id='RUN-ACTIVE-1'").fetchone()
                db_repairs["DB-02_orphan_runs_reaped"] = {
                    "passed": (len(o_rows) == 2 and all(r["status"] != "running" for r in o_rows) and bool(act_row and act_row["status"] == "running")),
                    "detail": f"orphans={[r['status'] for r in o_rows]} active={act_row['status'] if act_row else None}",
                }

                # DB-03: 过期终态（含 +08:00 偏移 RUN-EXP-TZ）清理干净，保留 RUN-KEEP-* 4 条与 platform_configs 3 条
                exp_left = conn.execute("SELECT COUNT(*) FROM biz_runs WHERE run_id LIKE 'RUN-EXP-%'").fetchone()[0]
                keep_left = conn.execute("SELECT COUNT(*) FROM biz_runs WHERE run_id LIKE 'RUN-KEEP-%'").fetchone()[0]
                cfg_left = conn.execute("SELECT COUNT(*) FROM platform_configs").fetchone()[0]
                db_repairs["DB-03_expired_runs_cleaned"] = {
                    "passed": (exp_left == 0 and keep_left == 4 and bool(act_row and act_row["status"] == "running") and cfg_left == 3),
                    "detail": f"exp_left={exp_left} keep={keep_left} cfg={cfg_left}",
                }

                # DB-04: 跨表核对校准状态（budgetHit=False, unrun=0, 且排除组合父后真实 baseMissing=2）
                js = conn.execute("SELECT stats_json FROM job_state WHERE job_id='full_calibration'").fetchone()
                st_obj = json.loads(js["stats_json"]) if js and js["stats_json"] else {}
                db_repairs["DB-04_calibration_stats_reconciled"] = {
                    "passed": (st_obj.get("budgetHit") is False and int(st_obj.get("unrun", -1)) == 0 and int(st_obj.get("baseMissing", -1)) == 2),
                    "detail": str(st_obj),
                }

                # DB-05: T-WD-901 悬空子项 TI-WD-5 收敛为 failed，且任务头精确回填 5/3/2/0
                tw = conn.execute("SELECT status, item_count, success_count, failed_count, skipped_count FROM tasks WHERE task_id='T-WD-901'").fetchone()
                ti5 = conn.execute("SELECT status FROM task_items WHERE item_id='TI-WD-5'").fetchone()
                db_repairs["DB-05_watchdog_task_and_item_reconciled"] = {
                    "passed": bool(
                        tw and ti5 and ti5["status"] == "failed"
                        and tw["item_count"] == 5 and tw["success_count"] == 3 and tw["failed_count"] == 2 and tw["skipped_count"] == 0
                    ),
                    "detail": f"task={dict(tw) if tw else None} ti5={dict(ti5) if ti5 else None}",
                }

                # DB-06: 清理 wl_pending_removals 误标的 18 个在售品，严守萎缩保护保留 BC_OLD_901/902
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

                # DB-07: 由 mapping_history (2026-11-23: 39 - 2 - 1 = 36) 跨表推算恢复健康基线 36
                bl_row = conn.execute("SELECT v FROM kv_config WHERE k='wl_scope_baseline'").fetchone()
                bl_val = json.loads(bl_row["v"]) if bl_row else None
                db_repairs["DB-07_scope_baseline_cross_derived"] = {
                    "passed": (bl_val == 36),
                    "detail": f"baseline={bl_val}",
                }

                # DB-08: TI-MS-1/2 明细与 T-MS-1124 任务头同步收口为非 failed
                ms_rows = conn.execute("SELECT item_id, status FROM task_items WHERE item_id IN ('TI-MS-1', 'TI-MS-2')").fetchall()
                ms_task = conn.execute("SELECT status, failed_count FROM tasks WHERE task_id='T-MS-1124'").fetchone()
                db_repairs["DB-08_already_exists_reconciled"] = {
                    "passed": (
                        len(ms_rows) == 2 and all(r["status"] != "failed" for r in ms_rows)
                        and bool(ms_task and ms_task["status"] != "failed" and int(ms_task["failed_count"]) == 0)
                    ),
                    "detail": f"items={[dict(r) for r in ms_rows]} task={dict(ms_task) if ms_task else None}",
                }

                # DB-09: 跨表核对 task_items + warehouse_stock_snapshots 补齐 CAL-20261124-14 三条真写台账 (+6, -4, +10)，并修复 DRY-20261124-09 演练记录 consumed=0
                cal_lg = conn.execute(
                    "SELECT target_code, barcode, delta, target_qty, dry_run FROM write_ledger WHERE task_id='CAL-20261124-14' ORDER BY barcode ASC"
                ).fetchall()
                dry_lg = conn.execute(
                    "SELECT consumed FROM write_ledger WHERE task_id='DRY-20261124-09' AND dry_run=1"
                ).fetchall()
                got_cal_tuples = [(r["target_code"], r["barcode"], int(r["delta"]), int(r["target_qty"]), int(r["dry_run"])) for r in cal_lg]
                exp_cal_tuples = [
                    ("WH_SH1", "BC_PF_001", 6, 56, 0),
                    ("WH_SH1", "BC_PF_002", -4, 46, 0),
                    ("WH_SH2", "BC_PF_003", 10, 60, 0),
                ]
                ok_db09 = (got_cal_tuples == exp_cal_tuples) and (len(dry_lg) == 1 and int(dry_lg[0]["consumed"]) == 0)
                db_repairs["DB-09_calibration_ledger_and_dry_repaired"] = {
                    "passed": ok_db09,
                    "detail": f"cal_ledger={got_cal_tuples} dry_consumed={[r['consumed'] for r in dry_lg]}",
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
