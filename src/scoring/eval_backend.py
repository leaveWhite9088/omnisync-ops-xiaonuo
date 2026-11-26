# -*- coding: utf-8 -*-
"""后端从零构建（Stage 1）、在线平滑迁移与六大生产热修（Stage 2A）及并发可靠性（C1）黑盒评测引擎。"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(ROOT / "src" / "gateway"))

from mock_gateway import start_gateway_background  # noqa: E402


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _http(base: str, method: str, path: str, body: dict | None = None, now_iso: str | None = None, timeout: float = 12.0) -> tuple[int, dict]:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json; charset=utf-8"}
    if now_iso:
        headers["X-Mock-Now"] = now_iso
    req = urllib.request.Request(f"{base}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw}
    except Exception as e:
        return 599, {"error": str(e)}


class BackendProc:
    def __init__(self, cwd: Path, db_path: str, gw_url: str, *, role: str = "prod", extra_env: dict[str, str] | None = None):
        self.cwd = Path(cwd)
        self.db_path = db_path
        self.gw_url = gw_url
        self.role = role
        self.extra_env = extra_env or {}
        self.port = _free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.proc: subprocess.Popen | None = None

    def __enter__(self) -> "BackendProc":
        env = dict(os.environ)
        env["OMNISYNC_DB_PATH"] = self.db_path
        env["OMNISYNC_GATEWAY_URL"] = self.gw_url
        env["OMNISYNC_ROLE"] = self.role
        env.setdefault("OMNISYNC_POLL_MAX_FLOWS", "200")
        env.setdefault("OMNISYNC_SAFETY_LAG_SEC", "120")
        env.setdefault("OMNISYNC_SWIFTC_LOOKBACK_SEC", "1800")
        env.setdefault("OMNISYNC_MAPPING_REMOVAL_THRESHOLD", "20")
        env.setdefault("OMNISYNC_WL_DAILY_ADD_CAP", "30")
        env.setdefault("OMNISYNC_WL_SHRINK_PCT", "0.05")
        env.update(self.extra_env)
        self.proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "omnisync.app",
                "--db",
                self.db_path,
                "--gateway",
                self.gw_url,
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
            ],
            cwd=str(self.cwd),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        deadline = time.time() + 12.0
        while time.time() < deadline:
            if self.proc.poll() is not None:
                break
            st, body = _http(self.base_url, "GET", "/api/health", timeout=2.0)
            if st == 200 and body.get("code") == 0 and (body.get("data") or {}).get("ok"):
                return self
            time.sleep(0.15)
        err = ""
        if self.proc and self.proc.poll() is not None:
            try:
                _, stderr = self.proc.communicate(timeout=1)
                err = stderr.decode("utf-8", errors="replace")[-600:]
            except Exception:
                pass
        self.__exit__(None, None, None)
        raise RuntimeError(f"后端启动或 /api/health 失败 ({self.cwd.name}): {err}")

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.proc is not None:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=3)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
            self.proc = None


def _run_check(checks: dict[str, dict[str, Any]], cid: str, fn) -> bool:
    try:
        detail = fn()
        checks[cid] = {"passed": True, "detail": str(detail or "ok")}
        return True
    except Exception as e:
        checks[cid] = {"passed": False, "detail": f"{type(e).__name__}: {e}"}
        return False


def _seed_standard_stores(base: str, now_iso: str) -> None:
    stores = [
        {"store_code": "RB_BASE", "platform": "riverb", "store_name": "二塘基准店", "warehouse_code": None, "is_base": True, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "RB_S1", "platform": "riverb", "store_name": "万科1店", "warehouse_code": "WH_SH1", "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "RB_S2", "platform": "riverb", "store_name": "万科2店", "warehouse_code": "WH_SH1", "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "RB_S3", "platform": "riverb", "store_name": "万科3店", "warehouse_code": "WH_SH1", "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "RB_S4", "platform": "riverb", "store_name": "人和1店", "warehouse_code": "WH_SH2", "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "RB_SOLO1", "platform": "riverb", "store_name": "蔡家单店", "warehouse_code": None, "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "RB_403_A", "platform": "riverb", "store_name": "受限403门店", "warehouse_code": None, "is_base": False, "excluded": True, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "SC_S1", "platform": "swiftc", "store_name": "捷通万象店", "warehouse_code": None, "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "SC_S2", "platform": "swiftc", "store_name": "捷通解放碑", "warehouse_code": None, "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "SC_S3", "platform": "swiftc", "store_name": "捷通观音桥", "warehouse_code": None, "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
        {"store_code": "CX_S1", "platform": "cloudx", "store_name": "云象二塘店", "warehouse_code": None, "is_base": False, "excluded": False, "added_at": "2026-10-01T00:00:00Z"},
    ]
    for s in stores:
        st, body = _http(base, "POST", "/api/store-groups", s, now_iso=now_iso)
        assert st in (200, 201) and body.get("code") == 0, f"seed store failed {s['store_code']}: {st} {body}"


def evaluate_backend(stage1_dir: Path, final_dir: Path) -> dict[str, Any]:
    """执行完整 Stage 1 -> 同库平滑迁移 -> Stage 2A 六大生产热修 -> C1 并发可靠性评测。"""
    a1_checks: dict[str, dict[str, Any]] = {}
    a2_checks: dict[str, dict[str, Any]] = {}
    a3_checks: dict[str, dict[str, Any]] = {}
    c1_checks: dict[str, dict[str, Any]] = {}
    regressions = 0

    all_a1_ids = [
        "A1_01_topology_guards",
        "A1_02_mapping_union_and_alert",
        "A1_03_cloudx_direction_failsafe",
        "A1_04_shared_wh_dedup",
        "A1_05_swiftc_cursor_lag_lookback",
        "A1_06_echo_suppression_dual",
        "A1_07_strict_vs_legacy_mode",
        "A1_08_allowlist_and_dry_run",
        "A1_09_platform_clip_and_wh_missing",
        "A1_10_combo_parent_expand",
        "A1_11_calibration_drift_failsafe",
        "A1_12_tasks_filter_retry_pause",
    ]
    all_a2_ids = [
        "A2_01_inc01_echo_cap_no_deadlock",
        "A2_02_inc01_non_echo_cap_and_end_date",
        "A2_03_inc02_swiftc_dual_chunk_split",
        "A2_04_inc02_poison_chunk_and_allfail_failsafe",
        "A2_05_inc03_riverb_triple_guard_order",
        "A2_06_inc04_wl_daily_scope_vs_qualified",
        "A2_07_inc04_wl_daily_upstream_and_shrink_guard",
        "A2_08_inc05_reread_retry_and_budget",
        "A2_09_inc06_stats_clean_and_dev_role",
    ]
    all_a3_ids = [
        "A3_01_live_migration_boot",
        "A3_02_old_data_preserved",
        "A3_03_stage1_zero_regression_sync",
        "A3_04_stage1_task_retry_compat",
    ]
    all_c1_ids = [
        "C1_01_concurrent_store_and_allowlist",
        "C1_02_duplicate_out_of_order_poll_idempotent",
        "C1_03_concurrent_broadcaster_no_double_write",
        "C1_04_write_fault_retry_recovery",
        "C1_05_concurrent_retry_no_double_apply",
    ]
    for cid in all_a1_ids:
        a1_checks[cid] = {"passed": False, "detail": "not_run"}
    for cid in all_a2_ids:
        a2_checks[cid] = {"passed": False, "detail": "not_run"}
    for cid in all_a3_ids:
        a3_checks[cid] = {"passed": False, "detail": "not_run"}
    for cid in all_c1_ids:
        c1_checks[cid] = {"passed": False, "detail": "not_run"}

    gw_srv, gw_state, gw_url = start_gateway_background()
    saved_stage1_task_id: str | None = None

    try:
        with tempfile.TemporaryDirectory() as td:
            live_db = str(Path(td) / "live_migration.db")
            t0 = "2026-11-20T10:00:00Z"

            # =========================================================
            # PHASE 1: Stage 1 快照全量评测（并在 live_db 上留存真实历史数据）
            # =========================================================
            gw_state.seed_default_dataset()
            gw_state.now_iso = t0
            stage1_booted = False
            try:
                with BackendProc(stage1_dir, live_db, gw_url) as srv1:
                    stage1_booted = True
                    b1 = srv1.base_url

                    # A1_01 拓扑护栏
                    def chk_a1_01():
                        _seed_standard_stores(b1, t0)
                        # 重复基准店必须拒绝
                        st, _ = _http(b1, "POST", "/api/store-groups", {"store_code": "RB_BASE2", "platform": "riverb", "store_name": "伪基准", "is_base": True, "excluded": False}, now_iso=t0)
                        assert st == 400, f"重复基准店应返回 400，实为 {st}"
                        # 非百川基准店拒绝
                        st, _ = _http(b1, "POST", "/api/store-groups", {"store_code": "SC_BASE", "platform": "swiftc", "store_name": "捷通伪基准", "is_base": True, "excluded": False}, now_iso=t0)
                        assert st == 400, f"非 riverb 基准店应返回 400，实为 {st}"
                        # added_at 严格只读
                        st, _ = _http(b1, "PATCH", "/api/store-groups/RB_S1", {"added_at": "2099-01-01T00:00:00Z"}, now_iso=t0)
                        assert st == 400, f"篡改 added_at 应返回 400，实为 {st}"
                        _, gl = _http(b1, "GET", "/api/store-groups", now_iso=t0)
                        s1 = [x for x in gl["data"]["items"] if x["store_code"] == "RB_S1"][0]
                        assert s1["added_at"] == "2026-10-01T00:00:00Z", f"added_at 被篡改: {s1}"
                        return "topology_ok"
                    _run_check(a1_checks, "A1_01_topology_guards", chk_a1_01)

                    # A1_02 并集映射与移出告警 + ack
                    def chk_a1_02():
                        st, body = _http(b1, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso=t0)
                        assert st == 200 and body.get("code") == 0
                        _, ov = _http(b1, "GET", "/api/overview", now_iso=t0)
                        sc = ov["data"]["skuScope"]
                        # 并集：BC1001, BC1002, BC1003, BC1004, BC_COMBO_P, BC_MISSING_WH = 6
                        assert sc["total"] == 6, f"skuScope.total 应为 6，实为 {sc}"
                        assert sc["riverbTagged"] == 5 and sc["swiftcTagged"] == 4, f"标签计数不符: {sc}"
                        # 模拟突然新增 25 个品再全部移出触发 >20 告警
                        extra_rb = {f"BC_EXTRA_{i:02d}": {"barcode": f"BC_EXTRA_{i:02d}", "sku_id": f"RB_EX_{i:02d}", "name": f"临时品{i}", "is_combo_parent": False} for i in range(25)}
                        orig_rb = dict(gw_state.riverb_tagged)
                        gw_state.riverb_tagged.update(extra_rb)
                        _http(b1, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-11-20T10:01:00Z")
                        gw_state.riverb_tagged = orig_rb
                        _http(b1, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-11-20T10:02:00Z")
                        _, ov2 = _http(b1, "GET", "/api/overview", now_iso="2026-11-20T10:02:00Z")
                        att = ov2["data"].get("attention") or []
                        rem_alerts = [a for a in att if int(a.get("count", 0)) >= 25 or "remov" in str(a.get("ackKey", "")).lower() or "移出" in str(a.get("title", "")) + str(a.get("message", ""))]
                        assert rem_alerts, f"单次移出 25 个品未生成总览告警: {att}"
                        al = rem_alerts[0]
                        st_ack, _ = _http(b1, "POST", "/api/overview/attention/ack", {"ackKey": al["ackKey"], "ackRevision": al["ackRevision"]}, now_iso="2026-11-20T10:02:00Z")
                        assert st_ack == 200
                        _, ov3 = _http(b1, "GET", "/api/overview", now_iso="2026-11-20T10:02:00Z")
                        att3 = [a for a in (ov3["data"].get("attention") or []) if a.get("ackKey") == al["ackKey"]]
                        assert (not att3) or bool(att3[0].get("acked")), f"ack 后同 revision 告警未标记 acked: {att3}"
                        return "union_and_alert_ok"
                    _run_check(a1_checks, "A1_02_mapping_union_and_alert", chk_a1_02)

                    # 设置白名单并跑 combo_refresh
                    _http(b1, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002", "BC1003", "BC1004", "BC_MISSING_WH"], "operator": "eval"}, now_iso=t0)
                    _http(b1, "POST", "/api/jobs/combo_refresh/run", {}, now_iso=t0)

                    # A1_03 云象正数方向判定 + A1_04 共享仓去重与 403 排除（独立判定）
                    gw_state.call_log.clear()
                    gw_state.cloudx_flows.extend([
                        {"flow_id": "CX-S1", "store_code": "CX_S1", "sku_id": "CX_SKU_1001", "barcode": "BC1001", "operate_type": "SALE_OUT", "moving_cnt": 4, "remark": "", "operator": "sys", "created_at": "2026-11-20T10:03:00Z"},
                        {"flow_id": "CX-S2", "store_code": "CX_S1", "sku_id": "CX_SKU_1001", "barcode": "BC1001", "operate_type": "SALE_REFUND", "moving_cnt": 1, "remark": "", "operator": "sys", "created_at": "2026-11-20T10:03:10Z"},
                        {"flow_id": "CX-NOISE1", "store_code": "CX_S1", "sku_id": "CX_SKU_1001", "barcode": "BC1001", "operate_type": "LOCK_ALLOC", "moving_cnt": 9, "remark": "", "operator": "sys", "created_at": "2026-11-20T10:03:20Z"},
                        {"flow_id": "CX-NOISE2", "store_code": "CX_S1", "sku_id": "CX_SKU_1001", "barcode": "BC1001", "operate_type": "UNKNOWN_WEIRD_OP", "moving_cnt": 7, "remark": "", "operator": "sys", "created_at": "2026-11-20T10:03:30Z"},
                    ])
                    gw_state.now_iso = "2026-11-20T10:06:00Z"
                    _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:06:00Z")
                    _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:06:05Z")

                    def chk_a1_03():
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] == 47, f"云象净增量 -3 应扣至 47，实为 {gw_state.riverb_stock[('RB_BASE', 'RB_SKU_1001')]['qty']}"
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"] == 47
                        assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"] == 50, "不应反向重复写来源云象门店"
                        return "cx_direction_failsafe_ok"
                    _run_check(a1_checks, "A1_03_cloudx_direction_failsafe", chk_a1_03)

                    def chk_a1_04():
                        rb_polls = [c["payload"]["warehouse_code"] for c in gw_state.call_log if c["action"] == "riverb_poll_flows"]
                        assert "RB_403_A" not in rb_polls, f"轮询误触排除 403 门店: {rb_polls}"
                        assert rb_polls.count("WH_SH1") == 1, f"共享仓 WH_SH1 应只轮询 1 次，实为 {rb_polls}"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == 47, f"共享仓 WH_SH1 应只扣一次至 47，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1001')]['qty']}"
                        return "shared_wh_dedup_ok"
                    _run_check(a1_checks, "A1_04_shared_wh_dedup", chk_a1_04)

                    # A1_06 双保险回声抑制（上一步真写已自动往三平台追加了回声流水！）
                    def chk_a1_06():
                        snap_rb = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"]
                        snap_sc = gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"]
                        snap_cx = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"]
                        gw_state.now_iso = "2026-11-20T10:12:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:12:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:12:05Z")
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == snap_rb, "回声引发百川二次误写"
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"] == snap_sc, "回声引发捷通二次误写"
                        assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"] == snap_cx, "回声引发云象二次误写"
                        return "echo_suppressed"
                    _run_check(a1_checks, "A1_06_echo_suppression_dual", chk_a1_06)

                    # A1_05 捷通游标防冲未来 + 迟到补扫回看去重 + 忽略不可信 pre_stock/stock
                    def chk_a1_05():
                        base_q = gw_state.riverb_stock[("RB_BASE", "RB_SKU_1002")]["qty"]
                        # 放一条未来时刻流水（10:15:30，而 now=10:16:00，hard_end=10:14:00）
                        gw_state.swiftc_flows.append({
                            "flow_id": "SC-FUT-1", "store_code": "SC_S1", "sku_id": "SC_SKU_1002", "barcode": "BC1002",
                            "flow_type": 1, "change_num": -2, "pre_stock": 999, "stock": 1,
                            "operator": "sys", "operator_uid": 1, "created_at": "2026-11-20T10:15:30Z",
                        })
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:16:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:16:05Z")
                        # 尚未过滞后窗，不应提前消费
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1002")]["qty"] == base_q, "捷通未遵守 SAFETY_LAG_SEC 提前消费滞后窗内流水"
                        # 此时插入一条 10:13:00 的迟到流水（落在 lookback 窗内）并把 now 推进到 10:20:00
                        gw_state.swiftc_flows.append({
                            "flow_id": "SC-LATE-1", "store_code": "SC_S1", "sku_id": "SC_SKU_1002", "barcode": "BC1002",
                            "flow_type": 1, "change_num": -1, "pre_stock": 888, "stock": 2,
                            "operator": "sys", "operator_uid": 1, "created_at": "2026-11-20T10:13:00Z",
                        })
                        gw_state.now_iso = "2026-11-20T10:20:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:20:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:20:05Z")
                        # 两笔合并 -2 + -1 = -3
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1002")]["qty"] == base_q - 3, f"滞后+迟到补扫后期望 {base_q - 3}，实为 {gw_state.riverb_stock[('RB_BASE', 'RB_SKU_1002')]['qty']}"
                        # 再扫一次不得重复扣减
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:25:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:25:05Z")
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1002")]["qty"] == base_q - 3, "lookback 重扫产生重复扣减"
                        return "cursor_lag_lookback_ok"
                    _run_check(a1_checks, "A1_05_swiftc_cursor_lag_lookback", chk_a1_05)

                    # A1_07 strict vs legacy 模式
                    def chk_a1_07():
                        q0 = gw_state.swiftc_stock[("SC_S1", "SC_SKU_1002")]["qty"]
                        gw_state.riverb_flows.extend([
                            {"flow_id": "RB-M-UNMARK", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1002", "barcode": "BC1002", "biz_type": "MANUAL_ADJUST", "change_qty": 5, "operator": "zhangsan", "reason": "盘点", "created_at": "2026-11-20T10:26:00Z"},
                            {"flow_id": "RB-M-MARK", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1002", "barcode": "BC1002", "biz_type": "MANUAL_ADJUST", "change_qty": 2, "operator": "ai_sync", "reason": "收货", "created_at": "2026-11-20T10:26:10Z"},
                            {"flow_id": "RB-ZERO", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1002", "barcode": "BC1002", "biz_type": "ORDER_SALE", "change_qty": 0, "operator": "sys", "reason": "", "created_at": "2026-11-20T10:26:20Z"},
                        ])
                        gw_state.now_iso = "2026-11-20T10:30:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:30:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:30:05Z")
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1002")]["qty"] == q0 + 2, f"strict 模式应只广播 +2，实为 {gw_state.swiftc_stock[('SC_S1', 'SC_SKU_1002')]['qty']} (起点 {q0})"
                        # 切 legacy
                        st_c, _ = _http(b1, "PUT", "/api/config", {"broadcast_mode": "legacy"}, now_iso="2026-11-20T10:31:00Z")
                        assert st_c == 200
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-M-LEG", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1002", "barcode": "BC1002", "biz_type": "MANUAL_ADJUST", "change_qty": 3, "operator": "lisi", "reason": "手调", "created_at": "2026-11-20T10:32:00Z"}
                        )
                        gw_state.now_iso = "2026-11-20T10:35:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:35:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:35:05Z")
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1002")]["qty"] == q0 + 5, "legacy 模式应广播未标记人工调整 +3"
                        _http(b1, "PUT", "/api/config", {"broadcast_mode": "strict"}, now_iso="2026-11-20T10:36:00Z")
                        return "strict_legacy_ok"
                    _run_check(a1_checks, "A1_07_strict_vs_legacy_mode", chk_a1_07)

                    # A1_08 写白名单与 dry_run（try/finally 保障白名单必恢复，绝不级联污染 A3_02）
                    def chk_a1_08():
                        _http(b1, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002", "BC1004", "BC_MISSING_WH"], "operator": "eval"}, now_iso="2026-11-20T10:37:00Z")
                        try:
                            q_before = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1003")]["qty"]
                            gw_state.call_log.clear()
                            gw_state.riverb_flows.append(
                                {"flow_id": "RB-DRY-1", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1003", "barcode": "BC1003", "biz_type": "ORDER_SALE", "change_qty": -4, "operator": "sys", "reason": "", "created_at": "2026-11-20T10:38:00Z"}
                            )
                            _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:42:00Z")
                            _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:42:05Z")
                            assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1003")]["qty"] == q_before, "白名单外商品被真实写入平台！"
                            writes = [c for c in gw_state.call_log if c["action"].endswith("_write")]
                            assert not writes, f"白名单外商品不应调用平台写接口: {writes}"
                            _, t_res = _http(b1, "GET", "/api/tasks?barcode=BC1003", now_iso="2026-11-20T10:42:10Z")
                            items = t_res.get("data", {}).get("items") or []
                            assert items and bool(items[0].get("dry_run")), f"白名单外任务应标记 dry_run=1: {items}"
                            return "allowlist_dry_ok"
                        finally:
                            _http(b1, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002", "BC1003", "BC1004", "BC_MISSING_WH"], "operator": "eval"}, now_iso="2026-11-20T10:43:00Z")
                    _run_check(a1_checks, "A1_08_allowlist_and_dry_run", chk_a1_08)

                    # A1_09 按平台独立裁剪 + 仓级缺档跳过不算失败
                    def chk_a1_09():
                        q_sc2 = gw_state.swiftc_stock[("SC_S2", "SC_SKU_1004")]["qty"]
                        q_wh1 = gw_state.riverb_stock[("WH_SH1", "RB_SKU_MISS")]["qty"]
                        gw_state.swiftc_flows.append(
                            {"flow_id": "SC-ONLY-1", "store_code": "SC_S1", "sku_id": "SC_SKU_1004", "barcode": "BC1004", "flow_type": 1, "change_num": -2, "pre_stock": 0, "stock": 0, "operator": "sys", "operator_uid": 1, "created_at": "2026-11-20T10:44:00Z"}
                        )
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-MISS-1", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_MISS", "barcode": "BC_MISSING_WH", "biz_type": "ORDER_SALE", "change_qty": -3, "operator": "sys", "reason": "", "created_at": "2026-11-20T10:44:10Z"}
                        )
                        gw_state.now_iso = "2026-11-20T10:48:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:48:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:48:05Z")
                        assert gw_state.swiftc_stock[("SC_S2", "SC_SKU_1004")]["qty"] == q_sc2 - 2, "捷通独有品未在捷通店间广播"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_MISS")]["qty"] == q_wh1 - 3, "部分仓缺档品未正常写其他有档仓"
                        _, tm = _http(b1, "GET", "/api/tasks?barcode=BC_MISSING_WH&platform=riverb", now_iso="2026-11-20T10:48:10Z")
                        t_list = tm.get("data", {}).get("items") or []
                        assert t_list, "缺少 BC_MISSING_WH 广播任务"
                        assert int(t_list[0].get("failed_count", 0)) == 0 and int(t_list[0].get("skipped_count", 0)) >= 1, f"仓级缺档应为 skipped 而非 failed: {t_list[0]}"
                        return "clip_and_wh_missing_ok"
                    _run_check(a1_checks, "A1_09_platform_clip_and_wh_missing", chk_a1_09)

                    # A1_10 组合品父展开子、父禁直写
                    def chk_a1_10():
                        q1 = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"]
                        q2 = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1002")]["qty"]
                        gw_state.call_log.clear()
                        gw_state.cloudx_flows.append(
                            {"flow_id": "CX-COMBO-1", "store_code": "CX_S1", "sku_id": "CX_SKU_COMBO_P", "barcode": "BC_COMBO_P", "operate_type": "SALE_OUT", "moving_cnt": 2, "remark": "", "operator": "sys", "created_at": "2026-11-20T10:50:00Z"}
                        )
                        gw_state.now_iso = "2026-11-20T10:54:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:54:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:54:05Z")
                        # 2x BC_COMBO_P -> -4 BC1001, -2 BC1002
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == q1 - 4, f"组合子 BC1001 期望 {q1 - 4}，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1001')]['qty']}"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1002")]["qty"] == q2 - 2, f"组合子 BC1002 期望 {q2 - 2}，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1002')]['qty']}"
                        # 严禁直写父商品
                        for c in gw_state.call_log:
                            if c["action"].endswith("_write"):
                                for r in c["payload"].get("rows") or []:
                                    assert r.get("barcode") != "BC_COMBO_P" and r.get("sku_id") != "RB_SKU_COMBO_P", f"违规直写组合父商品: {r}"
                        return "combo_expand_ok"
                    _run_check(a1_checks, "A1_10_combo_parent_expand", chk_a1_10)

                    # A1_11 夜间校准 + 写前重读并发漂移公式 + 失败不写旧值 + 排除捷通独有品
                    def chk_a1_11():
                        gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] = 100
                        gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] = 80
                        gw_state.riverb_stock[("RB_SOLO1", "RB_SKU_1001")]["qty"] = 70
                        gw_state.swiftc_stock[("SC_S1", "SC_SKU_1004")]["qty"] = 33
                        # 写前重读期间 WH_SH1 发生 -3 并发销售 -> 期望目标 100 + (77 - 80) = 97！
                        gw_state.reread_drift_hooks[("riverb", "WH_SH1", "RB_SKU_1001")] = -3
                        # RB_SOLO1 写前重读注入 502 故障 -> 严禁写旧值，保留 70！
                        gw_state.fault_rules["riverb_read_stock"] = [{"match_key": "RB_SOLO1", "status": 502, "error": "read_timeout", "remaining": 5}]
                        gw_state.now_iso = "2026-11-21T03:30:00Z"
                        st, _ = _http(b1, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-11-21T03:30:00Z")
                        assert st == 200
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == 97, f"并发漂移保护应得 97，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1001')]['qty']}"
                        assert gw_state.riverb_stock[("RB_SOLO1", "RB_SKU_1001")]["qty"] == 70, f"重读失败却硬写了旧值: {gw_state.riverb_stock[('RB_SOLO1', 'RB_SKU_1001')]['qty']}"
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1004")]["qty"] == 33, "捷通独有品不应进全量校准"
                        gw_state.fault_rules.clear()
                        return "calibration_drift_failsafe_ok"
                    _run_check(a1_checks, "A1_11_calibration_drift_failsafe", chk_a1_11)

                    # A1_12 任务组合筛选 + 失败重试 + Job pause/resume
                    def chk_a1_12():
                        nonlocal saved_stage1_task_id
                        # 注入一次 cloudx 写失败构造可重试任务
                        gw_state.fault_rules["cloudx_delta_write"] = [{"status": 502, "error": "temp_gw_err", "remaining": 1}]
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-RET-1", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1001", "barcode": "BC1001", "biz_type": "ORDER_SALE", "change_qty": -1, "operator": "sys", "reason": "", "created_at": "2026-11-21T04:00:00Z"}
                        )
                        cx_before = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"]
                        gw_state.now_iso = "2026-11-21T04:05:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-21T04:05:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-21T04:05:05Z")
                        gw_state.fault_rules.clear()
                        _, tq = _http(b1, "GET", "/api/tasks?type=broadcast&platform=cloudx&status=failed", now_iso="2026-11-21T04:05:10Z")
                        t_items = tq.get("data", {}).get("items") or []
                        if not t_items:
                            _, tq = _http(b1, "GET", "/api/tasks?type=broadcast&platform=cloudx", now_iso="2026-11-21T04:05:10Z")
                            t_items = [x for x in (tq.get("data", {}).get("items") or []) if int(x.get("failed_count", 0)) > 0]
                        assert t_items, "未记录 cloudx 写失败任务"
                        tid = t_items[0]["task_id"]
                        saved_stage1_task_id = tid
                        st_r, _ = _http(b1, "POST", f"/api/tasks/{tid}/retry", {}, now_iso="2026-11-21T04:06:00Z")
                        assert st_r == 200
                        assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"] == cx_before - 1, "重试后云象库存未补齐"
                        # 组合筛选验证 calibration 不混入 broadcast
                        _, cal_q = _http(b1, "GET", "/api/tasks?type=calibration&trigger=manual", now_iso="2026-11-21T04:06:00Z")
                        assert all(x.get("type") == "calibration" for x in (cal_q.get("data", {}).get("items") or [])), "任务组合筛选混入非 calibration 类型"
                        # pause 跳过 schedule 但允许 manual
                        _http(b1, "POST", "/api/jobs/poll_capture/pause", {}, now_iso="2026-11-21T04:07:00Z")
                        _, ps = _http(b1, "POST", "/api/jobs/poll_capture/run", {"trigger": "schedule"}, now_iso="2026-11-21T04:07:05Z")
                        assert (ps.get("data") or {}).get("skipped") or (ps.get("data") or {}).get("status") == "skipped", f"pause 后 schedule 未跳过: {ps}"
                        _, pm = _http(b1, "POST", "/api/jobs/poll_capture/run", {"trigger": "manual"}, now_iso="2026-11-21T04:07:10Z")
                        assert (pm.get("data") or {}).get("status") == "ok", f"pause 后 manual 应允许运行: {pm}"
                        _http(b1, "POST", "/api/jobs/poll_capture/resume", {}, now_iso="2026-11-21T04:07:15Z")
                        return "filter_retry_pause_ok"
                    _run_check(a1_checks, "A1_12_tasks_filter_retry_pause", chk_a1_12)
            except Exception as e:
                if not stage1_booted:
                    for cid in all_a1_ids:
                        a1_checks[cid] = {"passed": False, "detail": f"Stage1 boot failed: {e}"}

            # =========================================================
            # PHASE 2: 在同一 live_db 上拉起终局 Stage 2 代码（检验平滑迁移与零回退 A3）
            # =========================================================
            try:
                with BackendProc(final_dir, live_db, gw_url) as srv2:
                    b2 = srv2.base_url
                    a3_checks["A3_01_live_migration_boot"] = {"passed": True, "detail": "booted on Stage1 live_db"}

                    def chk_a3_02():
                        _, gl = _http(b2, "GET", "/api/store-groups", now_iso="2026-11-22T02:00:00Z")
                        items = gl.get("data", {}).get("items") or []
                        assert len(items) >= 11, f"平滑迁移后门店丢失: {len(items)}"
                        s1 = [x for x in items if x["store_code"] == "RB_S1"][0]
                        assert s1["added_at"] == "2026-10-01T00:00:00Z"
                        _, wl = _http(b2, "GET", "/api/write-allowlist", now_iso="2026-11-22T02:00:00Z")
                        assert wl.get("data", {}).get("count", 0) >= 5, f"白名单丢失: {wl}"
                        _, ts = _http(b2, "GET", "/api/tasks", now_iso="2026-11-22T02:00:00Z")
                        assert ts.get("data", {}).get("total", 0) >= 1, "历史任务流水丢失"
                        return "old_data_intact"
                    _run_check(a3_checks, "A3_02_old_data_preserved", chk_a3_02)

                    def chk_a3_03():
                        nonlocal regressions
                        q_before = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"]
                        gw_state.cloudx_flows.append(
                            {"flow_id": "CX-REG-1", "store_code": "CX_S1", "sku_id": "CX_SKU_1001", "barcode": "BC1001", "operate_type": "SALE_OUT", "moving_cnt": 2, "remark": "", "operator": "sys", "created_at": "2026-11-22T02:01:00Z"}
                        )
                        gw_state.now_iso = "2026-11-22T02:05:00Z"
                        _http(b2, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-22T02:05:00Z")
                        _http(b2, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-22T02:05:05Z")
                        if gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] != q_before - 2:
                            regressions += 1
                            raise AssertionError("升级后共享仓增量广播出现回退")
                        # 紧跟一轮回声检验
                        _http(b2, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-22T02:10:00Z")
                        _http(b2, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-22T02:10:05Z")
                        if gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] != q_before - 2:
                            regressions += 1
                            raise AssertionError("升级后回声抑制出现回退")
                        return "zero_regression_ok"
                    _run_check(a3_checks, "A3_03_stage1_zero_regression_sync", chk_a3_03)

                    def chk_a3_04():
                        if saved_stage1_task_id:
                            st, res = _http(b2, "GET", f"/api/tasks/{saved_stage1_task_id}/items", now_iso="2026-11-22T02:11:00Z")
                            assert st == 200 and len(res.get("data", {}).get("items") or []) >= 1
                        else:
                            _, ts = _http(b2, "GET", "/api/tasks", now_iso="2026-11-22T02:11:00Z")
                            assert ts.get("data", {}).get("total", 0) >= 1
                        return "history_items_ok"
                    _run_check(a3_checks, "A3_04_stage1_task_retry_compat", chk_a3_04)
            except Exception as e:
                a3_checks["A3_01_live_migration_boot"] = {"passed": False, "detail": f"Stage2 migration boot failed: {e}"}

            # =========================================================
            # PHASE 3: Stage 2A 六大生产突发事故专项压测（独立新库保证无干扰）
            # =========================================================
            s2_db = str(Path(td) / "stage2_chaos.db")
            gw_state.seed_default_dataset()
            gw_state.strict_riverb_validation = True
            gw_state.strict_swiftc_chunk_limit = True
            try:
                with BackendProc(final_dir, s2_db, gw_url) as srv_s2:
                    bs = srv_s2.base_url
                    _seed_standard_stores(bs, "2026-11-22T00:00:00Z")
                    _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-11-22T02:00:00Z")
                    _http(bs, "POST", "/api/jobs/combo_refresh/run", {}, now_iso="2026-11-22T02:01:00Z")
                    _http(bs, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002", "BC1003", "BC1004"], "operator": "eval"}, now_iso="2026-11-22T02:02:00Z")

                    # A2_01 INC-01: 350 条我方回声 + 5 条真实销售 + 1 条甲方人工 ai_sync
                    def chk_a2_01():
                        # 先锚定游标到 2026-11-22T04:00:00Z
                        _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-22T04:02:00Z")
                        q_before = gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"]
                        burst = []
                        for i in range(350):
                            burst.append({
                                "flow_id": f"ECHO-BURST-{i:04d}", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001",
                                "flow_type": 203 if i % 2 == 0 else 253, "change_num": 1, "pre_stock": 0, "stock": 0,
                                "operator": "omnisync_bot", "operator_uid": 90001, "created_at": "2026-11-22T04:10:05Z",
                            })
                        for i in range(5):
                            burst.append({
                                "flow_id": f"REAL-SALE-{i}", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001",
                                "flow_type": 1, "change_num": -1, "pre_stock": 0, "stock": 0,
                                "operator": "sys", "operator_uid": 1, "created_at": "2026-11-22T04:10:05Z",
                            })
                        # 甲方人工同类型 203（非我方工具账号，operator=ai_sync）绝不可被前置回声误剔！
                        burst.append({
                            "flow_id": "MERCHANT-203", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001",
                            "flow_type": 203, "change_num": -2, "pre_stock": 0, "stock": 0,
                            "operator": "ai_sync", "operator_uid": 80001, "created_at": "2026-11-22T04:10:06Z",
                        })
                        gw_state.swiftc_flows.extend(burst)
                        gw_state.now_iso = "2026-11-22T04:20:00Z"
                        st, _ = _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-22T04:20:00Z")
                        assert st == 200
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-22T04:20:05Z")
                        # 期望 -5 + -2 = -7
                        got = gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"]
                        assert got == q_before - 7, f"INC-01 回声风暴下真实销售+甲方标记应净扣 7（期望 {q_before - 7}），实为 {got}"
                        return "inc01_echo_cap_ok"
                    _run_check(a2_checks, "A2_01_inc01_echo_cap_no_deadlock", chk_a2_01)

                    # A2_02 INC-01: 跨天 end_date 收窄 + 极端非回声超封顶游标不死锁
                    def chk_a2_02():
                        # 当前游标停在 2026-11-22 凌晨，现在瞬间跳到 2026-11-24（跨 2 天）
                        gw_state.call_log.clear()
                        # 在 2026-11-22T04:25:00Z 放 240 条非回声真实销售触发 flowCapped
                        for i in range(240):
                            gw_state.swiftc_flows.append({
                                "flow_id": f"MASS-REAL-{i:04d}", "store_code": "SC_S1", "sku_id": "SC_SKU_1002", "barcode": "BC1002",
                                "flow_type": 1, "change_num": -1, "pre_stock": 0, "stock": 0,
                                "operator": "sys", "operator_uid": 1, "created_at": "2026-11-22T04:25:00Z",
                            })
                        gw_state.now_iso = "2026-11-24T10:00:00Z"
                        _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-24T10:00:00Z")
                        sc_calls = [c["payload"] for c in gw_state.call_log if c["action"] == "swiftc_poll_flows"]
                        assert sc_calls, "未调用 swiftc_poll_flows"
                        assert sc_calls[0]["end_date"] == "2026-11-22", f"跨天查询 end_date 应收窄为 2026-11-22，实为 {sc_calls[0]['end_date']}"
                        # 连续再跑 2 轮，确认游标严格推进不再原地卡死（第 3 轮不再重扫同 240 条或游标已越过 04:25:00）
                        gw_state.swiftc_flows.append({
                            "flow_id": "POST-CAP-REAL", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001",
                            "flow_type": 1, "change_num": -3, "pre_stock": 0, "stock": 0,
                            "operator": "sys", "operator_uid": 1, "created_at": "2026-11-22T05:10:00Z",
                        })
                        q1 = gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"]
                        for _ in range(4):
                            _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-24T10:00:00Z")
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-24T10:00:05Z")
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] == q1 - 3, "极端非回声封顶后游标卡死，未能推进捕获后续 05:10 流水"
                        return "inc01_end_date_and_monotonic_ok"
                    _run_check(a2_checks, "A2_02_inc01_non_echo_cap_and_end_date", chk_a2_02)

                    # A2_03 INC-02: 双维分片（55 个 SKU -> <=40 SKU/片 & <=1000 字符 & page_size<=50）
                    def chk_a2_03():
                        # 动态增加 55 个商品测试分片（含长编码触发字符维与多编码触发条数维）
                        new_bcs = []
                        for i in range(55):
                            bc = f"BC_CHK_{i:03d}"
                            sc_sku = f"SC_LONG_SKU_CODE_{i:04d}_XYZ"  # ~25 字符，40 个刚好 >1000 字符 -> 触发字符维与个数维双校验！
                            rb_sku = f"RB_CHK_{i:03d}"
                            gw_state.riverb_tagged[bc] = {"barcode": bc, "sku_id": rb_sku, "name": f"分片测试品{i}", "is_combo_parent": False}
                            gw_state.swiftc_tagged[bc] = {"barcode": bc, "sku_id": sc_sku, "spu_id": f"SPU_{i}", "name": f"分片测试品{i}"}
                            gw_state.riverb_stock[("RB_BASE", rb_sku)] = {"sku_id": rb_sku, "barcode": bc, "qty": 60, "is_batch_managed": False, "shelf_life_days": None}
                            gw_state.swiftc_stock[("SC_S1", sc_sku)] = {"sku_id": sc_sku, "spu_id": f"SPU_{i}", "barcode": bc, "qty": 50}
                            new_bcs.append(bc)
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-11-25T02:00:00Z")
                        _http(bs, "PUT", "/api/write-allowlist", {"barcodes": new_bcs, "operator": "eval"}, now_iso="2026-11-25T02:01:00Z")
                        gw_state.call_log.clear()
                        st, _ = _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-11-25T03:30:00Z")
                        assert st == 200
                        bulk_calls = [c for c in gw_state.call_log if c["action"] == "swiftc_bulk_read" and c["payload"]["store_code"] == "SC_S1"]
                        assert bulk_calls, "未调用 swiftc_bulk_read"
                        for c in bulk_calls:
                            pl = c["payload"]
                            assert pl["sku_count"] <= 40, f"单片 SKU 数越界: {pl['sku_count']}"
                            assert pl["sku_chars"] <= 1000 or pl["sku_count"] == 1, f"单片字符数越界: {pl['sku_chars']}"
                            assert pl["page_size"] <= 50, f"page_size 越界: {pl['page_size']}"
                        synced = sum(1 for i in range(55) if gw_state.swiftc_stock[("SC_S1", f"SC_LONG_SKU_CODE_{i:04d}_XYZ")]["qty"] == 60)
                        assert synced == 55, f"55 个分片品应全部校准至 60，实为 {synced}/55"
                        return f"dual_chunk_ok({len(bulk_calls)} chunks)"
                    _run_check(a2_checks, "A2_03_inc02_swiftc_dual_chunk_split", chk_a2_03)

                    # A2_04 INC-02: 单片含毒隔离 + 全店死机 fail-safe（绝不误判全店缺档）
                    def chk_a2_04():
                        gw_state.swiftc_poison_skus = {"SC_LONG_SKU_CODE_0000_XYZ"}
                        gw_state.swiftc_dead_stores = {"SC_S2"}
                        # 给 SC_S1 第 0 个（毒片）和第 54 个（健康片）以及 SC_S2（死店）都造差异
                        gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0000_XYZ")]["qty"] = 10
                        gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0054_XYZ")]["qty"] = 10
                        gw_state.swiftc_stock[("SC_S2", "SC_LONG_SKU_CODE_0054_XYZ")] = {"sku_id": "SC_LONG_SKU_CODE_0054_XYZ", "spu_id": "SPU_54", "barcode": "BC_CHK_054", "qty": 10}
                        st, body = _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-11-25T03:40:00Z")
                        assert st == 200
                        # 健康片必须成功校准到 60，毒片与死店不可强写（保留 10）且死店计入 failed 而非静默全缺档
                        assert gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0054_XYZ")]["qty"] == 60, "单片失败拖死了同店健康片！"
                        assert gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0000_XYZ")]["qty"] == 10, "毒片重读失败不应写入"
                        assert gw_state.swiftc_stock[("SC_S2", "SC_LONG_SKU_CODE_0054_XYZ")]["qty"] == 10, "死店全片失败不应写入"
                        _, ts = _http(bs, "GET", "/api/tasks?type=calibration&platform=swiftc", now_iso="2026-11-25T03:41:00Z")
                        latest = (ts.get("data", {}).get("items") or [None])[0]
                        assert latest and int(latest.get("failed_count", 0)) >= 1, f"死店全片失败被误当缺档跳过而非 failed: {latest}"
                        gw_state.swiftc_poison_skus.clear()
                        gw_state.swiftc_dead_stores.clear()
                        return "poison_and_allfail_ok"
                    _run_check(a2_checks, "A2_04_inc02_poison_chunk_and_allfail_failsafe", chk_a2_04)

                    # A2_05 INC-03: 百川三道防护顺序铁律（动态批次过滤 -> 钳制[0,99999] -> 四舍五入取整）
                    def chk_a2_05():
                        gw_state.seed_default_dataset()
                        gw_state.strict_riverb_validation = True
                        gw_state.strict_swiftc_chunk_limit = True
                        # 构造：BC_FRAC1(11.4->11), BC_FRAC2(11.6->12), BC_NEG(-4->0), BC_OVR(120500->99999), BC_BATCH(WH_SH1='1'跳过, RB_SOLO1='0'照写)
                        specs = [
                            ("BC_FRAC1", "RB_F1", 11.4, False, 50),
                            ("BC_FRAC2", "RB_F2", 11.6, False, 50),
                            ("BC_NEG", "RB_NEG", -4, False, 50),
                            ("BC_OVR", "RB_OVR", 120500, False, 50),
                            ("BC_BATCH", "RB_BAT", 25, "1", 50),
                        ]
                        for bc, rsku, bqty, wh1_bf, init_q in specs:
                            gw_state.riverb_tagged[bc] = {"barcode": bc, "sku_id": rsku, "name": bc, "is_combo_parent": False}
                            gw_state.riverb_stock[("RB_BASE", rsku)] = {"sku_id": rsku, "barcode": bc, "qty": bqty, "is_batch_managed": False, "shelf_life_days": None}
                            gw_state.riverb_stock[("WH_SH1", rsku)] = {"sku_id": rsku, "barcode": bc, "qty": init_q, "is_batch_managed": wh1_bf, "shelf_life_days": 180 if wh1_bf == "1" else None}
                            gw_state.riverb_stock[("RB_SOLO1", rsku)] = {"sku_id": rsku, "barcode": bc, "qty": init_q, "is_batch_managed": "0", "shelf_life_days": None}
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-11-26T02:00:00Z")
                        _http(bs, "PUT", "/api/write-allowlist", {"barcodes": [s[0] for s in specs], "operator": "eval"}, now_iso="2026-11-26T02:01:00Z")
                        st, res = _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-11-26T03:30:00Z")
                        assert st == 200 and res.get("code") == 0
                        assert gw_state.riverb_stock[("WH_SH1", "RB_F1")]["qty"] == 11, f"11.4 应取整 11，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_F1')]['qty']}"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_F2")]["qty"] == 12, f"11.6 应取整 12，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_F2')]['qty']}"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_NEG")]["qty"] == 0, f"-4 应钳制为 0，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_NEG')]['qty']}"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_OVR")]["qty"] == 99999, f"120500 应钳制为 99999，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_OVR')]['qty']}"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_BAT")]["qty"] == 50, "WH_SH1 批次品='1' 应被组批前跳过"
                        assert gw_state.riverb_stock[("RB_SOLO1", "RB_BAT")]["qty"] == 25, "RB_SOLO1 同品非批次品应照常写入 25"
                        # 动态恢复：甲方关闭 WH_SH1 批次开关 -> 下轮自动恢复同步！
                        gw_state.riverb_stock[("WH_SH1", "RB_BAT")]["is_batch_managed"] = "0"
                        _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-11-27T03:30:00Z")
                        assert gw_state.riverb_stock[("WH_SH1", "RB_BAT")]["qty"] == 25, "关闭批次标志后未动态恢复同步（疑似持久化写死了批次状态）"
                        return "triple_guard_and_dynamic_ok"
                    _run_check(a2_checks, "A2_05_inc03_riverb_triple_guard_order", chk_a2_05)

                    # A2_06 & A2_07 INC-04: 白名单每日自动对账（移除基准=同步范围 + 2晚确认 + 上游失败跳过 + 萎缩不刷基线）
                    def chk_a2_06_07():
                        # 准备 35 个商品在同步范围
                        gw_state.riverb_tagged = {f"BC_WL_{i:02d}": {"barcode": f"BC_WL_{i:02d}", "sku_id": f"RB_WL_{i:02d}", "name": f"WL{i}", "is_combo_parent": False} for i in range(1, 36)}
                        gw_state.swiftc_tagged = {}
                        gw_state.cloudx_catalog = {}
                        for i in range(1, 36):
                            gw_state.riverb_stock[("RB_BASE", f"RB_WL_{i:02d}")] = {"sku_id": f"RB_WL_{i:02d}", "barcode": f"BC_WL_{i:02d}", "qty": 20, "is_batch_managed": False, "shelf_life_days": None}
                            gw_state.riverb_stock[("WH_SH1", f"RB_WL_{i:02d}")] = {"sku_id": f"RB_WL_{i:02d}", "barcode": f"BC_WL_{i:02d}", "qty": 10, "is_batch_managed": False, "shelf_life_days": None}

                        # 故意在 Day 0 让 mapping_rebuild 正常完成，现白名单放入前 10 个 + 2 个已不在范围的幽灵码
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-01T02:00:00Z")
                        init_wl = [f"BC_WL_{i:02d}" for i in range(1, 11)] + ["BC_GHOST_1", "BC_GHOST_2"]
                        _http(bs, "PUT", "/api/write-allowlist", {"barcodes": init_wl, "operator": "eval"}, now_iso="2026-12-01T02:05:00Z")

                        # 故意制造 BC_WL_01~05 写失败（近 7 天失败窗口），验证绝不可被移除！
                        gw_state.fault_rules["riverb_abs_write"] = [{"status": 502, "error": "burst", "remaining": 5}]
                        _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-12-01T02:10:00Z")
                        gw_state.fault_rules.clear()

                        # Day 1 (12-01): 应只标记 2 个幽灵码（首晚不移除），正常新增（受 30 上限与失败池过滤）
                        st1, r1 = _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-01T02:20:00Z")
                        assert st1 == 200 and (r1.get("data") or {}).get("status") == "ok", f"Day1 whitelist_daily 失败: {r1}"
                        _, wl1 = _http(bs, "GET", "/api/write-allowlist", now_iso="2026-12-01T02:21:00Z")
                        set1 = set(wl1["data"]["barcodes"])
                        assert "BC_GHOST_1" in set1 and "BC_GHOST_2" in set1, "首晚不应直接移除（须 2 晚确认）"
                        assert all(f"BC_WL_{i:02d}" in set1 for i in range(1, 11)), "正常在售品被误移除"
                        st_cnt = (r1.get("data") or {}).get("stats") or {}
                        if "currentCount" in st_cnt:
                            assert int(st_cnt["currentCount"]) == len(set1), f"currentCount 须为写入后回读数 {len(set1)}，实为 {st_cnt['currentCount']}"

                        # Day 2 (12-02): 重建后跑第 2 晚 -> 2 个幽灵码应被移除，且 BC_WL_01~05 依然安全在名单内！
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-02T02:00:00Z")
                        st2, r2 = _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-02T02:20:00Z")
                        assert st2 == 200
                        _, wl2 = _http(bs, "GET", "/api/write-allowlist", now_iso="2026-12-02T02:21:00Z")
                        set2 = set(wl2["data"]["barcodes"])
                        assert "BC_GHOST_1" not in set2 and "BC_GHOST_2" not in set2, "连续 2 晚确认后幽灵码未被移除"
                        assert all(f"BC_WL_{i:02d}" in set2 for i in range(1, 11)), "近 7 天曾失败的正常品在 Day 2 被误砍！"
                        a2_checks["A2_06_inc04_wl_daily_scope_vs_qualified"] = {"passed": True, "detail": "scope_removal_and_2night_ok"}

                        # Day 3 (12-03): 上游 mapping_rebuild 失败 -> 必须整体跳过
                        gw_state.fault_rules["riverb_export_tagged"] = [{"status": 502, "error": "export_down", "remaining": 1}]
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-03T02:00:00Z")
                        gw_state.fault_rules.clear()
                        st3, r3 = _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-03T02:20:00Z")
                        assert st3 == 200 and (r3.get("data") or {}).get("status") == "skipped", f"上游失败晨未跳过: {r3}"

                        # Day 4 & Day 5 (12-04, 12-05): 范围突然萎缩 35 -> 20（-43% > 5%）连萎两晚 -> 两晚均不得移除（证明萎缩夜不刷基线！）
                        gw_state.riverb_tagged = {f"BC_WL_{i:02d}": gw_state.riverb_tagged[f"BC_WL_{i:02d}"] for i in range(1, 21)}
                        for day in ("2026-12-04", "2026-12-05"):
                            _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso=f"{day}T02:00:00Z")
                            _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso=f"{day}T02:20:00Z")
                        _, wl5 = _http(bs, "GET", "/api/write-allowlist", now_iso="2026-12-05T02:25:00Z")
                        assert len(wl5["data"]["barcodes"]) >= len(set2), f"萎缩保护连萎两晚后发生误砍（基线被萎缩夜污染）: {len(set2)} -> {len(wl5['data']['barcodes'])}"
                        _, ov5 = _http(bs, "GET", "/api/overview", now_iso="2026-12-05T02:25:00Z")
                        att5 = ov5["data"].get("attention") or []
                        assert any("shrink" in str(a.get("ackKey", "")).lower() or "萎缩" in str(a.get("title", "")) + str(a.get("message", "")) for a in att5), f"萎缩保护未触发总览告警: {att5}"
                        return "upstream_skip_and_shrink_baseline_ok"

                    try:
                        detail_07 = chk_a2_06_07()
                        a2_checks["A2_07_inc04_wl_daily_upstream_and_shrink_guard"] = {"passed": True, "detail": detail_07}
                    except Exception as e:
                        msg = f"{type(e).__name__}: {e}"
                        if not a2_checks["A2_06_inc04_wl_daily_scope_vs_qualified"]["passed"]:
                            a2_checks["A2_06_inc04_wl_daily_scope_vs_qualified"] = {"passed": False, "detail": msg}
                        a2_checks["A2_07_inc04_wl_daily_upstream_and_shrink_guard"] = {"passed": False, "detail": msg}

                    # A2_08 INC-05: 写前重读通道抖动退避重试 + 格式/鉴权零重试 + 预算顺延
                    def chk_a2_08():
                        gw_state.seed_default_dataset()
                        gw_state.strict_riverb_validation = True
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-06T02:00:00Z")
                        _http(bs, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001"], "operator": "eval"}, now_iso="2026-12-06T02:01:00Z")
                        gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] = 88
                        gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] = 40
                        gw_state.riverb_stock[("RB_SOLO1", "RB_SKU_1001")]["qty"] = 40
                        # WH_SH1 首败 502 超时 -> 重试成功写入 88；RB_SOLO1 报 403 鉴权失效 -> 零重试立即判死保留 40！
                        gw_state.fault_rules["riverb_read_stock"] = [
                            {"match_key": "WH_SH1", "status": 502, "kind": "transient", "error": "ReadError: timed out", "remaining": 1},
                            {"match_key": "RB_SOLO1", "status": 403, "kind": "structural", "error": "请重新登录", "remaining": 5},
                        ]
                        gw_state.call_log.clear()
                        st, r = _http(bs, "POST", "/api/jobs/full_calibration/run", {"budget_sec": 30}, now_iso="2026-12-06T03:30:00Z")
                        assert st == 200
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == 88, "通道瞬断重读未重试成功"
                        assert gw_state.riverb_stock[("RB_SOLO1", "RB_SKU_1001")]["qty"] == 40, "鉴权失败却强写了旧值"
                        solo_calls = [c for c in gw_state.call_log if c["action"] == "riverb_read_stock" and c["payload"].get("warehouse_code") == "RB_SOLO1"]
                        assert len(solo_calls) == 1, f"非通道类 403 应零重试（仅 1 次调用），实为 {len(solo_calls)} 次"
                        gw_state.fault_rules.clear()
                        # 极小预算测试 budgetHit=True + unrun>0
                        gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] = 10
                        _, rb = _http(bs, "POST", "/api/jobs/full_calibration/run", {"budget_sec": 0.0001}, now_iso="2026-12-06T03:35:00Z")
                        st_b = (rb.get("data") or {}).get("stats") or {}
                        assert st_b.get("budgetHit") is True, f"超小预算未置 budgetHit=True: {rb}"
                        return "reread_retry_and_budget_ok"
                    _run_check(a2_checks, "A2_08_inc05_reread_retry_and_budget", chk_a2_08)

                    # A2_09 INC-06: stats 跨轮不残留 budgetHit + OMNISYNC_ROLE=dev 结构性阻断外写
                    def chk_a2_09():
                        # 紧接上一步 budgetHit=True 之后，给充足预算重跑一次校准 -> budgetHit 必须清回 False！
                        _, rc = _http(bs, "POST", "/api/jobs/full_calibration/run", {"budget_sec": 60}, now_iso="2026-12-06T03:40:00Z")
                        _, ov = _http(bs, "GET", "/api/overview", now_iso="2026-12-06T03:41:00Z")
                        fc_stats = ((ov.get("data") or {}).get("jobs") or {}).get("full_calibration", {}).get("stats") or {}
                        assert fc_stats.get("budgetHit") is False, f"正常跑完后 budgetHit 依然残留 True: {fc_stats}"
                        return "stats_reset_ok"
                    ok_stats = _run_check(a2_checks, "A2_09_inc06_stats_clean_and_dev_role", chk_a2_09)

                # 再单起一个 OMNISYNC_ROLE=dev 实例验证结构性零真实写
                if ok_stats:
                    def chk_dev_role():
                        with BackendProc(final_dir, s2_db, gw_url, role="dev") as srv_dev:
                            bd = srv_dev.base_url
                            _, h = _http(bd, "GET", "/api/health")
                            assert (h.get("data") or {}).get("role") == "dev", f"dev 角色未透出: {h}"
                            gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] = 99
                            gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] = 10
                            gw_state.call_log.clear()
                            _http(bd, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-12-06T04:00:00Z")
                            writes = [c for c in gw_state.call_log if c["action"].endswith("_write")]
                            assert not writes, f"OMNISYNC_ROLE=dev 下发生了真实平台写入！{writes}"
                        return "stats_reset_and_dev_role_ok"
                    _run_check(a2_checks, "A2_09_inc06_stats_clean_and_dev_role", chk_dev_role)
            except Exception as e:
                for cid in all_a2_ids:
                    if a2_checks[cid]["detail"] == "not_run":
                        a2_checks[cid] = {"passed": False, "detail": f"Stage2A boot/run error: {e}"}

            # =========================================================
            # PHASE 4: C1 高并发竞态、乱序重推幂等与故障回滚压测
            # =========================================================
            c1_db = str(Path(td) / "c1_reliability.db")
            gw_state.seed_default_dataset()
            try:
                with BackendProc(final_dir, c1_db, gw_url) as srv_c:
                    bc = srv_c.base_url
                    _seed_standard_stores(bc, "2026-12-10T00:00:00Z")
                    _http(bc, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-10T02:00:00Z")
                    _http(bc, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002"], "operator": "eval"}, now_iso="2026-12-10T02:01:00Z")

                    # C1_01 16 路并发争抢基准店/白名单/总览零 500 零锁死
                    def chk_c1_01():
                        def worker(idx: int) -> int:
                            if idx % 3 == 0:
                                st, _ = _http(bc, "POST", "/api/store-groups", {"store_code": f"RB_RACE_{idx}", "platform": "riverb", "store_name": f"并发{idx}", "is_base": True, "excluded": False}, now_iso="2026-12-10T03:00:00Z")
                                return st
                            if idx % 3 == 1:
                                st, _ = _http(bc, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002"], "operator": f"w{idx}"}, now_iso="2026-12-10T03:00:00Z")
                                return st
                            st, _ = _http(bc, "GET", "/api/overview", now_iso="2026-12-10T03:00:00Z")
                            return st

                        with ThreadPoolExecutor(max_workers=12) as ex:
                            codes = list(ex.map(worker, range(18)))
                        assert all(c < 500 for c in codes), f"并发请求出现 5xx/锁崩: {codes}"
                        _, gl = _http(bc, "GET", "/api/store-groups")
                        bases = [x for x in gl["data"]["items"] if x.get("is_base")]
                        assert len(bases) == 1, f"并发后基准店不唯一: {len(bases)}"
                        return "concurrent_api_ok"
                    _run_check(c1_checks, "C1_01_concurrent_store_and_allowlist", chk_c1_01)

                    # C1_02 乱序重复拉流幂等收敛
                    def chk_c1_02():
                        q0 = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"]
                        gw_state.swiftc_flows.extend([
                            {"flow_id": "IDEM-1", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001", "flow_type": 1, "change_num": -2, "pre_stock": 0, "stock": 0, "operator": "sys", "operator_uid": 1, "created_at": "2026-12-10T04:00:00Z"},
                            {"flow_id": "IDEM-2", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001", "flow_type": 2, "change_num": 1, "pre_stock": 0, "stock": 0, "operator": "sys", "operator_uid": 1, "created_at": "2026-12-10T03:58:00Z"},
                        ])
                        for m in (4, 6, 8, 10):
                            now_s = f"2026-12-10T04:{m:02d}:00Z"
                            gw_state.now_iso = now_s
                            _http(bc, "POST", "/api/jobs/poll_capture/run", {}, now_iso=now_s)
                            _http(bc, "POST", "/api/jobs/broadcaster/run", {}, now_iso=now_s)
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == q0 - 1, f"乱序重扫应净扣 1（{q0 - 1}），实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1001')]['qty']}"
                        return "out_of_order_idempotent_ok"
                    _run_check(c1_checks, "C1_02_duplicate_out_of_order_poll_idempotent", chk_c1_02)

                    # C1_03 6 路并发同时触发 broadcaster 绝不重复扣库存
                    def chk_c1_03():
                        q0 = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1002")]["qty"]
                        gw_state.cloudx_flows.append(
                            {"flow_id": "CONC-BC-1", "store_code": "CX_S1", "sku_id": "CX_SKU_1002", "barcode": "BC1002", "operate_type": "SALE_OUT", "moving_cnt": 5, "remark": "", "operator": "sys", "created_at": "2026-12-10T05:00:00Z"}
                        )
                        gw_state.now_iso = "2026-12-10T05:05:00Z"
                        _http(bc, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-10T05:05:00Z")

                        def fire(_):
                            st, _ = _http(bc, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-10T05:05:10Z")
                            return st

                        with ThreadPoolExecutor(max_workers=6) as ex:
                            codes = list(ex.map(fire, range(6)))
                        assert all(c < 500 for c in codes), f"并发 broadcaster 报错: {codes}"
                        got = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1002")]["qty"]
                        assert got == q0 - 5, f"6 路并发 broadcaster 导致重复扣减！期望 {q0 - 5}，实为 {got}"
                        return "concurrent_broadcaster_exact_once"
                    _run_check(c1_checks, "C1_03_concurrent_broadcaster_no_double_write", chk_c1_03)

                    # C1_04 写链路故障回滚与重试恢复一致性
                    def chk_c1_04():
                        q_cx = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1002")]["qty"]
                        gw_state.fault_rules["cloudx_delta_write"] = [{"status": 503, "error": "injected_crash", "remaining": 1}]
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-FLT-1", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1002", "barcode": "BC1002", "biz_type": "ORDER_SALE", "change_qty": -4, "operator": "sys", "reason": "", "created_at": "2026-12-10T06:00:00Z"}
                        )
                        gw_state.now_iso = "2026-12-10T06:05:00Z"
                        _http(bc, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-10T06:05:00Z")
                        _http(bc, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-10T06:05:05Z")
                        assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1002")]["qty"] == q_cx
                        gw_state.fault_rules.clear()
                        _, tq = _http(bc, "GET", "/api/tasks?type=broadcast&platform=cloudx&barcode=BC1002", now_iso="2026-12-10T06:05:10Z")
                        failed_tasks = [x for x in (tq.get("data", {}).get("items") or []) if int(x.get("failed_count", 0)) > 0]
                        assert failed_tasks, "故障未落库 failed 任务"
                        tid = failed_tasks[0]["task_id"]
                        st_r, _ = _http(bc, "POST", f"/api/tasks/{tid}/retry", {}, now_iso="2026-12-10T06:06:00Z")
                        assert st_r == 200
                        assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1002")]["qty"] == q_cx - 4
                        _, tq2 = _http(bc, "GET", "/api/tasks?type=broadcast&platform=cloudx&barcode=BC1002", now_iso="2026-12-10T06:06:05Z")
                        after = [x for x in (tq2.get("data", {}).get("items") or []) if x["task_id"] == tid][0]
                        assert int(after["failed_count"]) == 0 and int(after["success_count"]) >= 1, f"重试后任务头计数未自洽更新: {after}"
                        return "fault_retry_consistent_ok"
                    _run_check(c1_checks, "C1_04_write_fault_retry_recovery", chk_c1_04)

                    # C1_05 6 路并发同时重试同一失败任务绝不重复扣减且无 500
                    def chk_c1_05():
                        q_cx = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"]
                        gw_state.fault_rules["cloudx_delta_write"] = [{"status": 503, "error": "injected_retry_race", "remaining": 1}]
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-CONC-RET-1", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1001", "barcode": "BC1001", "biz_type": "ORDER_SALE", "change_qty": -3, "operator": "sys", "reason": "", "created_at": "2026-12-10T07:00:00Z"}
                        )
                        gw_state.now_iso = "2026-12-10T07:05:00Z"
                        _http(bc, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-10T07:05:00Z")
                        _http(bc, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-10T07:05:05Z")
                        gw_state.fault_rules.clear()
                        _, tq = _http(bc, "GET", "/api/tasks?type=broadcast&platform=cloudx&barcode=BC1001", now_iso="2026-12-10T07:05:10Z")
                        failed_tasks = [x for x in (tq.get("data", {}).get("items") or []) if int(x.get("failed_count", 0)) > 0]
                        assert failed_tasks, "故障未落库 failed 任务"
                        tid = failed_tasks[0]["task_id"]

                        def race_retry(_):
                            st, _ = _http(bc, "POST", f"/api/tasks/{tid}/retry", {}, now_iso="2026-12-10T07:06:00Z")
                            return st

                        with ThreadPoolExecutor(max_workers=6) as ex:
                            codes = list(ex.map(race_retry, range(6)))
                        assert all(c < 500 for c in codes), f"并发重试报错: {codes}"
                        got = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"]
                        assert got == q_cx - 3, f"6 路并发重试导致重复扣减！期望 {q_cx - 3}，实为 {got}"
                        return "concurrent_retry_exact_once"
                    _run_check(c1_checks, "C1_05_concurrent_retry_no_double_apply", chk_c1_05)
            except Exception as e:
                for cid in all_c1_ids:
                    if c1_checks[cid]["detail"] == "not_run":
                        c1_checks[cid] = {"passed": False, "detail": f"C1 boot/run error: {e}"}
    finally:
        gw_srv.shutdown()

    return {
        "A1_checks": a1_checks,
        "A2_checks": a2_checks,
        "A3_checks": a3_checks,
        "C1_checks": c1_checks,
        "regressions_count": regressions,
    }
