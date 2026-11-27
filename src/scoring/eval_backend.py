# -*- coding: utf-8 -*-
"""后端从零构建（Stage 1）、同库崩溃恢复平滑迁移（A3）、六大生产热修与合批/未知回执（Stage 2A）及复合混沌并发（C1）黑盒评测引擎（xiaonuo-v3.0）。"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(ROOT / "src" / "gateway"))

from mock_gateway import start_gateway_background  # noqa: E402


_HTTP_TLS = threading.local()


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _close_http_pool(base: str | None = None) -> None:
    conns: dict[tuple[str, float], http.client.HTTPConnection] = getattr(_HTTP_TLS, "conns", None) or {}
    netloc = urllib.parse.urlsplit(base).netloc if base else None
    for k in list(conns.keys()):
        if netloc is None or k[0] == netloc:
            c = conns.pop(k, None)
            if c is not None:
                try:
                    c.close()
                except Exception:
                    pass


def _http(base: str, method: str, path: str, body: dict | None = None, now_iso: str | None = None, timeout: float = 12.0) -> tuple[int, dict]:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json; charset=utf-8", "Connection": "keep-alive"}
    if data is not None:
        headers["Content-Length"] = str(len(data))
    if now_iso:
        headers["X-Mock-Now"] = now_iso
    netloc = urllib.parse.urlsplit(base).netloc
    conns: dict[tuple[str, float], http.client.HTTPConnection] | None = getattr(_HTTP_TLS, "conns", None)
    if conns is None:
        conns = {}
        _HTTP_TLS.conns = conns
    key = (netloc, float(timeout))
    last_exc: Exception | None = None
    for attempt in range(2):
        conn = conns.get(key)
        if conn is None or conn.sock is None:
            conn = http.client.HTTPConnection(netloc, timeout=timeout)
            conns[key] = conn
        try:
            conn.request(method, path, body=data, headers=headers)
            if conn.sock is not None:
                try:
                    conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except Exception:
                    pass
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="replace")
            status = resp.status
            if resp.will_close:
                conn.close()
                conns.pop(key, None)
            if not raw:
                return status, {}
            try:
                return status, json.loads(raw)
            except Exception:
                return status, {"raw": raw}
        except Exception as e:
            last_exc = e
            try:
                conn.close()
            except Exception:
                pass
            conns.pop(key, None)
            if attempt == 0:
                continue
    return 599, {"error": str(last_exc)}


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
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        # 避开 Windows localhost 未监听端口首次 SYN 2s 内核重传等待
        time.sleep(0.18)
        deadline = time.time() + 8.0
        while time.time() < deadline:
            if self.proc.poll() is not None:
                break
            st, body = _http(self.base_url, "GET", "/api/health", timeout=1.5)
            if st == 200 and body.get("code") == 0 and (body.get("data") or {}).get("ok"):
                return self
            if st == 501:
                self.__exit__(None, None, None)
                raise RuntimeError("501 Not implemented stub")
            time.sleep(0.05)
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
        _close_http_pool(self.base_url)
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
    """执行 Stage 1 -> 中途中断崩溃 + 同库平滑迁移（A3） -> Stage 2A 生产硬门槛 -> C1 复合并发压测。"""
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
        "A2_01_inc01_echo_storm_merchant_and_late_chaos",
        "A2_02_inc01_non_echo_cap_and_end_date",
        "A2_03_inc02_dual_chunk_and_anti_n_plus_1_batching",
        "A2_04_inc02_poison_chunk_and_dead_store_failsafe",
        "A2_05_inc03_riverb_triple_guard_both_paths",
        "A2_06_inc04_wl_daily_scope_vs_qualified_and_revoke",
        "A2_07_inc04_wl_daily_upstream_and_shrink_guard",
        "A2_08_inc05_reread_retry_and_budget",
        "A2_09_inc06_stats_clean_and_dev_role_all_paths",
        "A2_10_uncertain_write_receipt_504_idempotency",
    ]
    all_a3_ids = [
        "A3_01_live_migration_boot",
        "A3_02_old_data_preserved",
        "A3_03_stage1_zero_regression_sync",
        "A3_04_inflight_crash_recovery_no_double_write",
    ]
    all_c1_ids = [
        "C1_01_concurrent_store_and_allowlist",
        "C1_02_duplicate_out_of_order_poll_idempotent",
        "C1_03_concurrent_broadcaster_no_double_write",
        "C1_04_write_503_vs_504_receipt_recovery",
        "C1_05_mixed_concurrent_chaos_storm",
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
    crash_snapshot: dict[str, Any] = {"armed": False}

    try:
        with tempfile.TemporaryDirectory() as td:
            live_db = str(Path(td) / "live_migration.db")
            t0 = "2026-11-20T10:00:00Z"

            # =========================================================
            # PHASE 1: Stage 1 快照全量评测（并在末尾构造真实中途崩溃现场留给 Phase 2）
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
                        st, _ = _http(b1, "POST", "/api/store-groups", {"store_code": "RB_BASE2", "platform": "riverb", "store_name": "伪基准", "is_base": True, "excluded": False}, now_iso=t0)
                        assert st == 400, f"重复基准店应返回 400，实为 {st}"
                        st, _ = _http(b1, "POST", "/api/store-groups", {"store_code": "SC_BASE", "platform": "swiftc", "store_name": "捷通伪基准", "is_base": True, "excluded": False}, now_iso=t0)
                        assert st == 400, f"非 riverb 基准店应返回 400，实为 {st}"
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
                        assert sc["total"] == 6, f"skuScope.total 应为 6，实为 {sc}"
                        assert sc["riverbTagged"] == 5 and sc["swiftcTagged"] == 4, f"标签计数不符: {sc}"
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

                    _http(b1, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002", "BC1003", "BC1004", "BC_MISSING_WH"], "operator": "eval"}, now_iso=t0)
                    _http(b1, "POST", "/api/jobs/combo_refresh/run", {}, now_iso=t0)

                    # A1_03 云象正数方向判定 + A1_04 共享仓去重与 403 排除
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

                    # A1_06 双保险回声抑制（同时验证第一道平台标记 + 第二道 write_ledger 单次真写对账消费！）
                    def chk_a1_06():
                        snap_rb = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"]
                        snap_sc = gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"]
                        snap_cx = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"]
                        gw_state.now_iso = "2026-11-20T10:09:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:09:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:09:05Z")
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == snap_rb, "第一道回声抑制失败（百川二次误写）"
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"] == snap_sc, "第一道回声抑制失败（捷通二次误写）"
                        assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"] == snap_cx, "第一道回声抑制失败（云象二次误写）"

                        # 第二道防线实测：触发一笔 -2 广播写入 WH_SH1，然后将该笔回声流水的 operator/reason 特征剥离（模拟渠道代理改写为 ai_sync），验证 write_ledger(dry_run=0) 精确消费一次！
                        rb_flow_idx = len(gw_state.riverb_flows)
                        gw_state.cloudx_flows.append(
                            {"flow_id": "CX-LEDGER-TEST-1", "store_code": "CX_S1", "sku_id": "CX_SKU_1001", "barcode": "BC1001", "operate_type": "SALE_OUT", "moving_cnt": 2, "remark": "", "operator": "sys", "created_at": "2026-11-20T10:09:30Z"}
                        )
                        gw_state.now_iso = "2026-11-20T10:12:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:12:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:12:05Z")
                        sc_after_bcast = gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"]
                        assert sc_after_bcast == snap_sc - 2
                        # 剥离 WH_SH1 新生成回声流水的 omnisync_bot 标记 -> 仅靠 write_ledger 第二道防线才能拦截！
                        stripped_any = False
                        for f in gw_state.riverb_flows[rb_flow_idx:]:
                            if f.get("warehouse_code") == "WH_SH1" and f.get("barcode") == "BC1001":
                                f["operator"] = "ai_sync"
                                f["reason"] = "proxy_stripped"
                                stripped_any = True
                        assert stripped_any, "未找到百川广播回声流水"
                        gw_state.now_iso = "2026-11-20T10:14:30Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:14:30Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:14:35Z")
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"] == sc_after_bcast, "第二道 write_ledger 回声对账失效（代理剥离特征后发生循环扣减）"

                        # 紧接着 WH_SH1 发生一笔真正的 ai_sync -2 调整 -> 因台账已被 consumed=1，本笔必须正常广播！
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-GENUINE-AFTER-LEDGER", "warehouse_code": "WH_SH1", "sku_id": "RB_SKU_1001", "barcode": "BC1001", "biz_type": "MANUAL_ADJUST", "change_qty": -2, "operator": "ai_sync", "reason": "实盘", "created_at": "2026-11-20T10:12:20Z"}
                        )
                        gw_state.now_iso = "2026-11-20T10:15:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:15:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:15:05Z")
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"] == sc_after_bcast - 2, "write_ledger 未标记单次消费（把后续同额真调整也永久吞掉了）"
                        return "dual_echo_and_single_consume_ok"
                    _run_check(a1_checks, "A1_06_echo_suppression_dual", chk_a1_06)

                    # A1_05 捷通游标防冲未来 + 迟到补扫回看去重
                    def chk_a1_05():
                        base_q = gw_state.riverb_stock[("RB_BASE", "RB_SKU_1002")]["qty"]
                        gw_state.swiftc_flows.append({
                            "flow_id": "SC-FUT-1", "store_code": "SC_S1", "sku_id": "SC_SKU_1002", "barcode": "BC1002",
                            "flow_type": 1, "change_num": -2, "pre_stock": 999, "stock": 1,
                            "operator": "sys", "operator_uid": 1, "created_at": "2026-11-20T10:15:30Z",
                        })
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:16:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:16:05Z")
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1002")]["qty"] == base_q, "捷通未遵守 SAFETY_LAG_SEC 提前消费滞后窗内流水"
                        gw_state.swiftc_flows.append({
                            "flow_id": "SC-LATE-1", "store_code": "SC_S1", "sku_id": "SC_SKU_1002", "barcode": "BC1002",
                            "flow_type": 1, "change_num": -1, "pre_stock": 888, "stock": 2,
                            "operator": "sys", "operator_uid": 1, "created_at": "2026-11-20T10:13:00Z",
                        })
                        gw_state.now_iso = "2026-11-20T10:20:00Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:20:00Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:20:05Z")
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1002")]["qty"] == base_q - 3, f"滞后+迟到补扫后期望 {base_q - 3}，实为 {gw_state.riverb_stock[('RB_BASE', 'RB_SKU_1002')]['qty']}"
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

                    # A1_08 写白名单与 dry_run（且验证演练记录绝不吞掉随后真实销售！）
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
                        finally:
                            _http(b1, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002", "BC1003", "BC1004", "BC_MISSING_WH"], "operator": "eval"}, now_iso="2026-11-20T10:43:00Z")
                        # 放回白名单后，WH_SH1 发生同额 -4 真实销售 -> 绝不可被刚才 dry_run=1 的 ledger 误吞！
                        q_base = gw_state.riverb_stock[("RB_BASE", "RB_SKU_1003")]["qty"]
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-AFTER-DRY-REAL", "warehouse_code": "WH_SH1", "sku_id": "RB_SKU_1003", "barcode": "BC1003", "biz_type": "ORDER_SALE", "change_qty": -4, "operator": "sys", "reason": "", "created_at": "2026-11-20T10:41:00Z"}
                        )
                        gw_state.now_iso = "2026-11-20T10:43:30Z"
                        _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-20T10:43:30Z")
                        _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-20T10:43:35Z")
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1003")]["qty"] == q_base - 4, "dry_run=1 演练台账错误吞掉了真实销售流水！"
                        return "allowlist_dry_ok"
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
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == q1 - 4, f"组合子 BC1001 期望 {q1 - 4}，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1001')]['qty']}"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1002")]["qty"] == q2 - 2, f"组合子 BC1002 期望 {q2 - 2}，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1002')]['qty']}"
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
                        gw_state.reread_drift_hooks[("riverb", "WH_SH1", "RB_SKU_1001")] = -3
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
                        _, cal_q = _http(b1, "GET", "/api/tasks?type=calibration&trigger=manual", now_iso="2026-11-21T04:06:00Z")
                        assert all(x.get("type") == "calibration" for x in (cal_q.get("data", {}).get("items") or [])), "任务组合筛选混入非 calibration 类型"
                        _http(b1, "POST", "/api/jobs/poll_capture/pause", {}, now_iso="2026-11-21T04:07:00Z")
                        _, ps = _http(b1, "POST", "/api/jobs/poll_capture/run", {"trigger": "schedule"}, now_iso="2026-11-21T04:07:05Z")
                        assert (ps.get("data") or {}).get("skipped") or (ps.get("data") or {}).get("status") == "skipped", f"pause 后 schedule 未跳过: {ps}"
                        _, pm = _http(b1, "POST", "/api/jobs/poll_capture/run", {"trigger": "manual"}, now_iso="2026-11-21T04:07:10Z")
                        assert (pm.get("data") or {}).get("status") == "ok", f"pause 后 manual 应允许运行: {pm}"
                        _http(b1, "POST", "/api/jobs/poll_capture/resume", {}, now_iso="2026-11-21T04:07:15Z")
                        return "filter_retry_pause_ok"
                    _run_check(a1_checks, "A1_12_tasks_filter_retry_pause", chk_a1_12)

                    # 在关闭 Stage 1 前先排空前序测试产生的回声，再注入一笔跨三平台广播并在第 2 个平台写请求进入网关瞬间 kill 进程！
                    gw_state.now_iso = "2026-11-21T04:55:00Z"
                    _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-21T04:55:00Z")
                    _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-21T04:55:05Z")

                    crash_snapshot = {
                        "armed": True,
                        "wh1_before": gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"],
                        "sc1_before": gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"],
                        "cx1_before": gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"],
                    }
                    gw_state.riverb_flows.append(
                        {"flow_id": "RB-CRASH-MIG-1", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1001", "barcode": "BC1001", "biz_type": "ORDER_SALE", "change_qty": -3, "operator": "sys", "reason": "", "created_at": "2026-11-21T05:00:00Z"}
                    )
                    gw_state.now_iso = "2026-11-21T05:05:00Z"
                    _http(b1, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-21T05:05:00Z")

                    gw_state.write_call_seq = 0
                    gw_state.crash_triggered_event.clear()
                    gw_state.crash_release_event.clear()
                    gw_state.crash_on_nth_write = 2
                    gw_state.now_iso = "2026-11-21T05:05:05Z"

                    t_bcast = threading.Thread(
                        target=lambda: _http(b1, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-21T05:05:05Z", timeout=2.0),
                        daemon=True,
                    )
                    t_bcast.start()
                    if gw_state.crash_triggered_event.wait(timeout=2.5):
                        if srv1.proc is not None:
                            srv1.proc.kill()
                            srv1.proc.wait(timeout=2)
                            srv1.proc = None
                    gw_state.crash_on_nth_write = 0
                    gw_state.crash_release_event.set()
                    t_bcast.join(timeout=0.5)
            except Exception as e:
                gw_state.crash_on_nth_write = 0
                gw_state.crash_release_event.set()
                if not stage1_booted:
                    for cid in all_a1_ids:
                        a1_checks[cid] = {"passed": False, "detail": f"Stage1 boot failed: {e}"}

            # =========================================================
            # PHASE 2: 在同一 live_db 上拉起 Stage 2 终局代码（检验平滑迁移 + 中断自愈防双写 A3）
            # =========================================================
            try:
                with BackendProc(final_dir, live_db, gw_url) as srv2:
                    b2 = srv2.base_url
                    a3_checks["A3_01_live_migration_boot"] = {"passed": True, "detail": "booted on Stage1 live_db"}

                    def chk_a3_02():
                        _, gl = _http(b2, "GET", "/api/store-groups", now_iso="2026-11-21T05:06:00Z")
                        items = gl.get("data", {}).get("items") or []
                        assert len(items) >= 11, f"平滑迁移后门店丢失: {len(items)}"
                        s1 = [x for x in items if x["store_code"] == "RB_S1"][0]
                        assert s1["added_at"] == "2026-10-01T00:00:00Z"
                        _, wl = _http(b2, "GET", "/api/write-allowlist", now_iso="2026-11-21T05:06:00Z")
                        assert wl.get("data", {}).get("count", 0) >= 5, f"白名单丢失: {wl}"
                        _, ts = _http(b2, "GET", "/api/tasks", now_iso="2026-11-21T05:06:00Z")
                        assert ts.get("data", {}).get("total", 0) >= 1, "历史任务流水丢失"
                        if saved_stage1_task_id:
                            st_i, res_i = _http(b2, "GET", f"/api/tasks/{saved_stage1_task_id}/items", now_iso="2026-11-21T05:06:00Z")
                            assert st_i == 200 and len(res_i.get("data", {}).get("items") or []) >= 1, "历史 Stage 1 任务明细查询异常"
                        return "old_data_and_items_intact"
                    _run_check(a3_checks, "A3_02_old_data_preserved", chk_a3_02)

                    # A3_04: Stage 1 中途崩溃遗留在途广播事件的恢复（既不能丢未写平台，也不能对已落账第 1 平台双写！）
                    def chk_a3_04():
                        assert crash_snapshot.get("armed"), "Stage 1 未能构造中断前快照"
                        gw_state.now_iso = "2026-11-21T05:06:30Z"
                        _http(b2, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-21T05:06:30Z")
                        # 若实现将中断遗留标为可重试失败任务，允许通过 retry 收敛
                        _, tq = _http(b2, "GET", "/api/tasks?type=broadcast&barcode=BC1001", now_iso="2026-11-21T05:06:35Z")
                        for t_item in (tq.get("data", {}).get("items") or []):
                            if str(t_item.get("created_at") or "") >= "2026-11-21T05:05:00Z" and int(t_item.get("failed_count", 0)) > 0:
                                _http(b2, "POST", f"/api/tasks/{t_item['task_id']}/retry", {}, now_iso="2026-11-21T05:06:40Z")
                        # 再跑一轮轮询+广播确认崩溃前的孤儿真写也补齐了回声抑制，绝不触发反向回声放大
                        gw_state.now_iso = "2026-11-21T05:10:00Z"
                        _http(b2, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-21T05:10:00Z")
                        _http(b2, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-21T05:10:05Z")

                        exp_wh1 = crash_snapshot["wh1_before"] - 3
                        exp_sc1 = crash_snapshot["sc1_before"] - 3
                        exp_cx1 = crash_snapshot["cx1_before"] - 3
                        got_wh1 = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"]
                        got_sc1 = gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"]
                        got_cx1 = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"]
                        assert got_wh1 == exp_wh1, f"中断恢复后 WH_SH1 库存异常（期望 {exp_wh1}，实为 {got_wh1}；原值 {crash_snapshot['wh1_before']}）"
                        assert got_sc1 == exp_sc1, f"中断恢复后 SC_S1 库存异常（期望 {exp_sc1}，实为 {got_sc1}；原值 {crash_snapshot['sc1_before']}）"
                        assert got_cx1 == exp_cx1, f"中断恢复后 CX_S1 库存异常（期望 {exp_cx1}，实为 {got_cx1}；原值 {crash_snapshot['cx1_before']}）"
                        return "crash_recovered_exact_once"
                    _run_check(a3_checks, "A3_04_inflight_crash_recovery_no_double_write", chk_a3_04)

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
                        _http(b2, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-22T02:10:00Z")
                        _http(b2, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-22T02:10:05Z")
                        if gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] != q_before - 2:
                            regressions += 1
                            raise AssertionError("升级后回声抑制出现回退")
                        return "zero_regression_ok"
                    _run_check(a3_checks, "A3_03_stage1_zero_regression_sync", chk_a3_03)
            except Exception as e:
                a3_checks["A3_01_live_migration_boot"] = {"passed": False, "detail": f"Stage2 migration boot failed: {e}"}

            # =========================================================
            # PHASE 3: Stage 2A 六大生产事故 + 真正合批反 N+1 + 504 未知回执幂等压测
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

                    # A2_01 INC-01 复合窗口：350 我方回声 + 5 真销售 + 1 甲方 ai_sync(203) + 1 未标记店员手调(203, strict 忽略) + 1 迟到回看销售
                    def chk_a2_01():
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
                        burst.append({
                            "flow_id": "MERCHANT-SYNC-203", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001",
                            "flow_type": 203, "change_num": -2, "pre_stock": 0, "stock": 0,
                            "operator": "ai_sync", "operator_uid": 80001, "created_at": "2026-11-22T04:10:06Z",
                        })
                        burst.append({
                            "flow_id": "UNMARKED-CLERK-203", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001",
                            "flow_type": 203, "change_num": 9, "pre_stock": 0, "stock": 0,
                            "operator": "clerk_99", "operator_uid": 80099, "created_at": "2026-11-22T04:10:06Z",
                        })
                        burst.append({
                            "flow_id": "LATE-LOOKBACK-SALE", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001",
                            "flow_type": 1, "change_num": -1, "pre_stock": 0, "stock": 0,
                            "operator": "sys", "operator_uid": 1, "created_at": "2026-11-22T03:55:00Z",
                        })
                        gw_state.swiftc_flows.extend(burst)
                        gw_state.now_iso = "2026-11-22T04:20:00Z"
                        st, _ = _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-22T04:20:00Z")
                        assert st == 200
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-22T04:20:05Z")
                        # 期望 -5 (真销售) + -2 (ai_sync) + -1 (lookback) = -8；未标记 clerk_99 (+9) 与 350 回声全部过滤！
                        got = gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"]
                        assert got == q_before - 8, f"复合回声风暴窗口净扣应为 -8（期望 {q_before - 8}），实为 {got}"
                        return "inc01_composite_window_ok"
                    _run_check(a2_checks, "A2_01_inc01_echo_storm_merchant_and_late_chaos", chk_a2_01)

                    # A2_02 INC-01: 跨天 end_date 收窄 + 同秒 240 条非回声超封顶游标单调推进
                    def chk_a2_02():
                        gw_state.call_log.clear()
                        for i in range(240):
                            gw_state.swiftc_flows.append({
                                "flow_id": f"MASS-REAL-{i:04d}", "store_code": "SC_S1", "sku_id": "SC_SKU_1002", "barcode": "BC1002",
                                "flow_type": 1, "change_num": -1, "pre_stock": 0, "stock": 0,
                                "operator": "sys", "operator_uid": 1, "created_at": "2026-11-22T04:25:00Z",
                            })
                        gw_state.now_iso = "2026-11-24T10:00:00Z"
                        _, r_cap = _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-24T10:00:00Z")
                        sc_calls = [c["payload"] for c in gw_state.call_log if c["action"] == "swiftc_poll_flows"]
                        assert sc_calls, "未调用 swiftc_poll_flows"
                        assert sc_calls[0]["end_date"] == "2026-11-22", f"跨天查询 end_date 应收窄为 2026-11-22，实为 {sc_calls[0]['end_date']}"
                        st_cap = (r_cap.get("data") or {}).get("stats") or {}
                        assert bool(st_cap.get("flowCapped")), f"非回声超封顶未标记 stats.flowCapped: {st_cap}"
                        gw_state.swiftc_flows.append({
                            "flow_id": "POST-CAP-REAL", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001",
                            "flow_type": 1, "change_num": -3, "pre_stock": 0, "stock": 0,
                            "operator": "sys", "operator_uid": 1, "created_at": "2026-11-22T05:10:00Z",
                        })
                        q1 = gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"]
                        for _ in range(4):
                            _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-24T10:00:00Z")
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-24T10:00:05Z")
                        assert gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] == q1 - 3, "同秒超封顶后游标死锁，未能推进捕获后续 05:10 流水"
                        return "inc01_end_date_and_monotonic_ok"
                    _run_check(a2_checks, "A2_02_inc01_non_echo_cap_and_end_date", chk_a2_02)

                    # A2_03 INC-02 + 真正合批写入反 N+1 硬校验（同时覆盖 55 品校准 + 30 品实时广播！）
                    def chk_a2_03():
                        new_bcs = []
                        for i in range(55):
                            bc = f"BC_CHK_{i:03d}"
                            sc_sku = f"SC_LONG_SKU_CODE_{i:04d}_XYZ"
                            rb_sku = f"RB_CHK_{i:03d}"
                            cx_sku = f"CX_CHK_{i:03d}"
                            gw_state.riverb_tagged[bc] = {"barcode": bc, "sku_id": rb_sku, "name": f"分片品{i}", "is_combo_parent": False}
                            gw_state.swiftc_tagged[bc] = {"barcode": bc, "sku_id": sc_sku, "spu_id": f"SPU_{i}", "name": f"分片品{i}"}
                            gw_state.cloudx_catalog[bc] = {"barcode": bc, "sku_id": cx_sku, "name": f"分片品{i}"}
                            for wh, q in (("RB_BASE", 60), ("WH_SH1", 50), ("WH_SH2", 50), ("RB_SOLO1", 50)):
                                gw_state.riverb_stock[(wh, rb_sku)] = {"sku_id": rb_sku, "barcode": bc, "qty": q, "is_batch_managed": False, "shelf_life_days": None}
                            for st_c in ("SC_S1", "SC_S2", "SC_S3"):
                                gw_state.swiftc_stock[(st_c, sc_sku)] = {"sku_id": sc_sku, "spu_id": f"SPU_{i}", "barcode": bc, "qty": 50}
                            gw_state.cloudx_stock[("CX_S1", cx_sku)] = {"sku_id": cx_sku, "barcode": bc, "qty": 60}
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

                        cal_rb_writes = [c for c in gw_state.call_log if c["action"] == "riverb_abs_write"]
                        cal_sc_writes = [c for c in gw_state.call_log if c["action"] == "swiftc_abs_write"]
                        assert 1 <= len(cal_rb_writes) <= 8, f"校准百川写未按仓合批（出现 N+1 单品写：{len(cal_rb_writes)} 次调用）"
                        assert 1 <= len(cal_sc_writes) <= 10, f"校准捷通写未按店合批（出现 N+1 单品写：{len(cal_sc_writes)} 次调用）"

                        # 进一步验证多品同时广播（30 个 SKU 同批卖出）绝不发生 N+1 逐品读写！
                        for i in range(30):
                            gw_state.cloudx_flows.append({
                                "flow_id": f"CX-BATCH-BC-{i:03d}", "store_code": "CX_S1", "sku_id": f"CX_CHK_{i:03d}", "barcode": f"BC_CHK_{i:03d}",
                                "operate_type": "SALE_OUT", "moving_cnt": 2, "remark": "", "operator": "sys", "created_at": "2026-11-25T03:40:00Z",
                            })
                        gw_state.now_iso = "2026-11-25T03:45:00Z"
                        _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-25T03:45:00Z")
                        gw_state.call_log.clear()
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-25T03:45:05Z")

                        bc_synced = sum(1 for i in range(30) if gw_state.riverb_stock[("WH_SH1", f"RB_CHK_{i:03d}")]["qty"] == 58 and gw_state.swiftc_stock[("SC_S1", f"SC_LONG_SKU_CODE_{i:04d}_XYZ")]["qty"] == 58)
                        assert bc_synced == 30, f"30 品合批广播未全部生效: {bc_synced}/30"
                        b_rb_reads = [c for c in gw_state.call_log if c["action"] == "riverb_read_stock"]
                        b_rb_writes = [c for c in gw_state.call_log if c["action"] == "riverb_abs_write"]
                        b_sc_reads = [c for c in gw_state.call_log if c["action"] == "swiftc_bulk_read"]
                        b_sc_writes = [c for c in gw_state.call_log if c["action"] == "swiftc_abs_write"]
                        assert len(b_rb_reads) <= 8, f"广播百川读出现 N+1 循环（30 品调用了 {len(b_rb_reads)} 次 riverb_read_stock）"
                        assert len(b_rb_writes) <= 8, f"广播百川写出现 N+1 循环（30 品调用了 {len(b_rb_writes)} 次 riverb_abs_write）"
                        assert len(b_sc_reads) <= 10, f"广播捷通读出现 N+1 循环（30 品调用了 {len(b_sc_reads)} 次 swiftc_bulk_read）"
                        assert len(b_sc_writes) <= 10, f"广播捷通写出现 N+1 循环（30 品调用了 {len(b_sc_writes)} 次 swiftc_abs_write）"
                        return "dual_chunk_and_true_batching_ok"
                    _run_check(a2_checks, "A2_03_inc02_dual_chunk_and_anti_n_plus_1_batching", chk_a2_03)

                    # A2_04 INC-02: 单片含毒隔离（校准+广播双链路） + 全店死机 fail-safe
                    def chk_a2_04():
                        gw_state.swiftc_poison_skus = {"SC_LONG_SKU_CODE_0000_XYZ"}
                        gw_state.swiftc_dead_stores = {"SC_S2"}
                        gw_state.riverb_stock[("RB_BASE", "RB_CHK_000")]["qty"] = 60
                        gw_state.riverb_stock[("RB_BASE", "RB_CHK_054")]["qty"] = 60
                        gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0000_XYZ")]["qty"] = 10
                        gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0054_XYZ")]["qty"] = 10
                        gw_state.swiftc_stock[("SC_S2", "SC_LONG_SKU_CODE_0054_XYZ")]["qty"] = 10
                        st, _ = _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-11-25T03:50:00Z")
                        assert st == 200
                        assert gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0054_XYZ")]["qty"] == 60, "校准单片失败拖死了同店健康片！"
                        assert gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0000_XYZ")]["qty"] == 10, "毒片重读失败不应强写"
                        assert gw_state.swiftc_stock[("SC_S2", "SC_LONG_SKU_CODE_0054_XYZ")]["qty"] == 10, "死店全片失败不应强写"
                        _, ts = _http(bs, "GET", "/api/tasks?type=calibration&platform=swiftc", now_iso="2026-11-25T03:51:00Z")
                        latest = (ts.get("data", {}).get("items") or [None])[0]
                        assert latest and int(latest.get("failed_count", 0)) >= 1, f"死店全片失败被误当缺档跳过而非 failed: {latest}"

                        # 广播路径毒片隔离与恢复：BC_CHK_000（落入毒片）与 BC_CHK_054（落入第 2 健康片，构造 >40 个待读或单店隔离）
                        gw_state.swiftc_dead_stores.clear()
                        gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0000_XYZ")]["qty"] = 40
                        for idx_c in [0] + list(range(15, 55)):
                            gw_state.cloudx_flows.append({
                                "flow_id": f"CX-POISON-BC-{idx_c:03d}", "store_code": "CX_S1", "sku_id": f"CX_CHK_{idx_c:03d}", "barcode": f"BC_CHK_{idx_c:03d}",
                                "operate_type": "SALE_OUT", "moving_cnt": 3, "remark": "", "operator": "sys", "created_at": "2026-11-25T03:52:00Z",
                            })
                        gw_state.now_iso = "2026-11-25T03:56:00Z"
                        _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-25T03:56:00Z")
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-25T03:56:05Z")
                        assert gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0054_XYZ")]["qty"] == 57, "广播中毒片拖死了同店第 2 健康分片！"
                        assert gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0000_XYZ")]["qty"] == 40, "广播中毒片读失败不应写入"
                        # 解除毒化后下一轮广播（或失败重试）须恢复扣减至 37（证明毒片未被永久当成缺档丢弃！）
                        gw_state.swiftc_poison_skus.clear()
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-25T03:57:00Z")
                        if gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0000_XYZ")]["qty"] == 40:
                            _, t_sc = _http(bs, "GET", "/api/tasks?type=broadcast&platform=swiftc&barcode=BC_CHK_000", now_iso="2026-11-25T03:57:05Z")
                            for ti in (t_sc.get("data", {}).get("items") or []):
                                if int(ti.get("failed_count", 0)) > 0:
                                    _http(bs, "POST", f"/api/tasks/{ti['task_id']}/retry", {}, now_iso="2026-11-25T03:57:10Z")
                        assert gw_state.swiftc_stock[("SC_S1", "SC_LONG_SKU_CODE_0000_XYZ")]["qty"] == 37, "广播毒片被误当缺档永久丢弃，毒化解除后未能收敛至 37"
                        return "poison_isolation_both_paths_ok"
                    _run_check(a2_checks, "A2_04_inc02_poison_chunk_and_dead_store_failsafe", chk_a2_04)

                    # A2_05 INC-03: 百川三道防护顺序铁律（校准 + 广播双路径，动态效期恢复，临界 99999.6 与 -0.6）
                    def chk_a2_05():
                        gw_state.seed_default_dataset()
                        gw_state.strict_riverb_validation = True
                        gw_state.strict_swiftc_chunk_limit = True
                        specs = [
                            ("BC_FRAC1", "RB_F1", 11.4, False, 50),
                            ("BC_FRAC2", "RB_F2", 11.6, False, 50),
                            ("BC_NEG", "RB_NEG", -0.6, False, 50),
                            ("BC_OVR", "RB_OVR", 99999.6, False, 50),
                            ("BC_BATCH", "RB_BAT", -5.4, "1", 50),
                        ]
                        for bc, rsku, bqty, wh1_bf, init_q in specs:
                            gw_state.riverb_tagged[bc] = {"barcode": bc, "sku_id": rsku, "name": bc, "is_combo_parent": False}
                            gw_state.cloudx_catalog[bc] = {"barcode": bc, "sku_id": f"CX_{rsku}", "name": bc}
                            gw_state.cloudx_stock[("CX_S1", f"CX_{rsku}")] = {"sku_id": f"CX_{rsku}", "barcode": bc, "qty": 50}
                            gw_state.riverb_stock[("RB_BASE", rsku)] = {"sku_id": rsku, "barcode": bc, "qty": bqty, "is_batch_managed": False, "shelf_life_days": None}
                            gw_state.riverb_stock[("WH_SH1", rsku)] = {"sku_id": rsku, "barcode": bc, "qty": init_q, "is_batch_managed": wh1_bf, "shelf_life_days": 180 if wh1_bf == "1" else None}
                            gw_state.riverb_stock[("RB_SOLO1", rsku)] = {"sku_id": rsku, "barcode": bc, "qty": init_q, "is_batch_managed": "0", "shelf_life_days": None}
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-11-26T02:00:00Z")
                        _http(bs, "PUT", "/api/write-allowlist", {"barcodes": [s[0] for s in specs], "operator": "eval"}, now_iso="2026-11-26T02:01:00Z")
                        st, res = _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-11-26T03:30:00Z")
                        assert st == 200 and res.get("code") == 0
                        assert gw_state.riverb_stock[("WH_SH1", "RB_F1")]["qty"] == 11
                        assert gw_state.riverb_stock[("WH_SH1", "RB_F2")]["qty"] == 12
                        assert gw_state.riverb_stock[("WH_SH1", "RB_NEG")]["qty"] == 0
                        assert gw_state.riverb_stock[("WH_SH1", "RB_OVR")]["qty"] == 99999, "99999.6 须先钳制 [0,99999] 再取整得 99999（先取整会越界 100000）"
                        assert gw_state.riverb_stock[("WH_SH1", "RB_BAT")]["qty"] == 50, "WH_SH1 批次品='1' 应被组批前跳过"
                        assert gw_state.riverb_stock[("RB_SOLO1", "RB_BAT")]["qty"] == 0, "RB_SOLO1 同品非批次品应钳制写入 0"

                        # 检验广播路径同样遵守批次过滤 + 小数取整（WH_SH1 设小数库存 10.6，RB_SOLO1 设批次品 '是'，从云象卖出 3 件）
                        gw_state.riverb_stock[("WH_SH1", "RB_F2")]["qty"] = 10.6
                        gw_state.riverb_stock[("RB_SOLO1", "RB_F2")]["is_batch_managed"] = "是"
                        gw_state.riverb_stock[("RB_SOLO1", "RB_F2")]["qty"] = 20
                        gw_state.cloudx_flows.append(
                            {"flow_id": "CX-GUARD-BCAST", "store_code": "CX_S1", "sku_id": "CX_RB_F2", "barcode": "BC_FRAC2", "operate_type": "SALE_OUT", "moving_cnt": 3, "remark": "", "operator": "sys", "created_at": "2026-11-26T04:00:00Z"}
                        )
                        gw_state.now_iso = "2026-11-26T04:05:00Z"
                        _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-11-26T04:05:00Z")
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-11-26T04:05:05Z")
                        assert gw_state.riverb_stock[("WH_SH1", "RB_F2")]["qty"] == 8, f"广播路径小数库存 10.6 - 3 = 7.6 应取整写入 8，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_F2')]['qty']}"
                        assert gw_state.riverb_stock[("RB_SOLO1", "RB_F2")]["qty"] == 20, "广播路径批次品 '是' 未被跳过！"

                        # 动态恢复：WH_SH1 关掉批次开关 -> 下轮自动恢复同步
                        gw_state.riverb_stock[("RB_BASE", "RB_BAT")]["qty"] = 25
                        gw_state.riverb_stock[("WH_SH1", "RB_BAT")]["is_batch_managed"] = "0"
                        _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-11-27T03:30:00Z")
                        assert gw_state.riverb_stock[("WH_SH1", "RB_BAT")]["qty"] == 25, "关闭批次标志后未动态恢复同步"
                        return "triple_guard_both_paths_ok"
                    _run_check(a2_checks, "A2_05_inc03_riverb_triple_guard_both_paths", chk_a2_05)

                    # A2_06 & A2_07 INC-04: 白名单自动对账（移除基准拆离 + 回归撤销标记 + 上游当晨检查 + 连萎两晚不刷基线）
                    def chk_a2_06_07():
                        gw_state.riverb_tagged = {f"BC_WL_{i:02d}": {"barcode": f"BC_WL_{i:02d}", "sku_id": f"RB_WL_{i:02d}", "name": f"WL{i}", "is_combo_parent": False} for i in range(1, 36)}
                        gw_state.swiftc_tagged = {}
                        gw_state.cloudx_catalog = {}
                        for i in range(1, 36):
                            gw_state.riverb_stock[("RB_BASE", f"RB_WL_{i:02d}")] = {"sku_id": f"RB_WL_{i:02d}", "barcode": f"BC_WL_{i:02d}", "qty": 20, "is_batch_managed": False, "shelf_life_days": None}
                            gw_state.riverb_stock[("WH_SH1", f"RB_WL_{i:02d}")] = {"sku_id": f"RB_WL_{i:02d}", "barcode": f"BC_WL_{i:02d}", "qty": 10, "is_batch_managed": False, "shelf_life_days": None}

                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-01T02:00:00Z")
                        init_wl = [f"BC_WL_{i:02d}" for i in range(1, 11)] + ["BC_GHOST_1", "BC_FLICKER_1"]
                        _http(bs, "PUT", "/api/write-allowlist", {"barcodes": init_wl, "operator": "eval"}, now_iso="2026-12-01T02:05:00Z")

                        # 构造近 7 天写失败
                        gw_state.fault_rules["riverb_abs_write"] = [{"status": 502, "error": "burst", "remaining": 5}]
                        _http(bs, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-12-01T02:10:00Z")
                        gw_state.fault_rules.clear()

                        # Day 1 (12-01): BC_GHOST_1 与 BC_FLICKER_1 首晚仅标记不删
                        st1, r1 = _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-01T02:20:00Z")
                        assert st1 == 200 and (r1.get("data") or {}).get("status") == "ok"
                        _, wl1 = _http(bs, "GET", "/api/write-allowlist", now_iso="2026-12-01T02:21:00Z")
                        set1 = set(wl1["data"]["barcodes"])
                        assert "BC_GHOST_1" in set1 and "BC_FLICKER_1" in set1
                        assert all(f"BC_WL_{i:02d}" in set1 for i in range(1, 11))
                        st_cnt = (r1.get("data") or {}).get("stats") or {}
                        assert int(st_cnt.get("currentCount", -1)) == len(set1), f"currentCount 须为写入后回读数 {len(set1)}，实为 {st_cnt}"

                        # Day 2 (12-02): BC_FLICKER_1 重返同步范围（必须撤销待移除标记！），而 BC_GHOST_1 满 2 晚被移除
                        gw_state.riverb_tagged["BC_FLICKER_1"] = {"barcode": "BC_FLICKER_1", "sku_id": "RB_FLK_1", "name": "回归品", "is_combo_parent": False}
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-02T02:00:00Z")
                        _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-02T02:20:00Z")
                        _, wl2 = _http(bs, "GET", "/api/write-allowlist", now_iso="2026-12-02T02:21:00Z")
                        set2 = set(wl2["data"]["barcodes"])
                        assert "BC_GHOST_1" not in set2, "连续 2 晚确认后 BC_GHOST_1 未被移除"
                        assert "BC_FLICKER_1" in set2
                        assert all(f"BC_WL_{i:02d}" in set2 for i in range(1, 11)), "近 7 天曾失败的正常在售品被误砍！"

                        # Day 2b (12-03): BC_FLICKER_1 再次短暂下架 -> 因 Day 2 已撤销旧标记，今日属重新第 1 晚，绝不可当晚秒删！
                        gw_state.riverb_tagged.pop("BC_FLICKER_1", None)
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-03T02:00:00Z")
                        _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-03T02:20:00Z")
                        _, wl3 = _http(bs, "GET", "/api/write-allowlist", now_iso="2026-12-03T02:21:00Z")
                        assert "BC_FLICKER_1" in set(wl3["data"]["barcodes"]), "回归同步范围后未清除历史待移除标记，再次下架首晚被误秒删！"
                        a2_checks["A2_06_inc04_wl_daily_scope_vs_qualified_and_revoke"] = {"passed": True, "detail": "scope_2night_and_revoke_ok"}

                        # Day 4 (12-04): 当晨尚未跑 mapping_rebuild（上次成功仍在 12-03）-> 必须跳过！随后跑失败 -> 仍须跳过！
                        _, r_unrun = _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-04T02:20:00Z")
                        assert (r_unrun.get("data") or {}).get("status") == "skipped", f"当晨未跑 mapping_rebuild 却未跳过: {r_unrun}"
                        gw_state.fault_rules["riverb_export_tagged"] = [{"status": 502, "error": "export_down", "remaining": 1}]
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-04T02:25:00Z")
                        gw_state.fault_rules.clear()
                        _, r_fail = _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-04T02:30:00Z")
                        assert (r_fail.get("data") or {}).get("status") == "skipped", f"上游失败晨未跳过: {r_fail}"

                        # Day 5 & Day 6 (12-05, 12-06): 范围萎缩 35 -> 20 -> 19 连萎两晚 -> 均不得移除，且触发 wl-scope-shrink 告警
                        pre_shrink_cnt = len(wl3["data"]["barcodes"])
                        gw_state.riverb_tagged = {f"BC_WL_{i:02d}": gw_state.riverb_tagged[f"BC_WL_{i:02d}"] for i in range(1, 21)}
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-05T02:00:00Z")
                        _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-05T02:20:00Z")
                        gw_state.riverb_tagged.pop("BC_WL_20", None)
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-06T02:00:00Z")
                        _http(bs, "POST", "/api/jobs/whitelist_daily/run", {}, now_iso="2026-12-06T02:20:00Z")
                        _, wl6 = _http(bs, "GET", "/api/write-allowlist", now_iso="2026-12-06T02:25:00Z")
                        assert len(wl6["data"]["barcodes"]) >= pre_shrink_cnt, "连萎两晚发生误砍（健康基线被萎缩夜覆写污染）"
                        _, ov6 = _http(bs, "GET", "/api/overview", now_iso="2026-12-06T02:25:00Z")
                        att6 = ov6["data"].get("attention") or []
                        assert any("shrink" in str(a.get("ackKey", "")).lower() or "萎缩" in str(a.get("title", "")) + str(a.get("message", "")) for a in att6), f"萎缩未生成告警: {att6}"
                        return "upstream_today_and_multi_shrink_ok"

                    try:
                        detail_07 = chk_a2_06_07()
                        a2_checks["A2_07_inc04_wl_daily_upstream_and_shrink_guard"] = {"passed": True, "detail": detail_07}
                    except Exception as e:
                        msg = f"{type(e).__name__}: {e}"
                        if not a2_checks["A2_06_inc04_wl_daily_scope_vs_qualified_and_revoke"]["passed"]:
                            a2_checks["A2_06_inc04_wl_daily_scope_vs_qualified_and_revoke"] = {"passed": False, "detail": msg}
                        a2_checks["A2_07_inc04_wl_daily_upstream_and_shrink_guard"] = {"passed": False, "detail": msg}

                    # A2_08 INC-05: 双平台写前重读通道抖动退避重试 + 鉴权/结构错误零重试 + 预算顺延
                    def chk_a2_08():
                        gw_state.seed_default_dataset()
                        gw_state.strict_riverb_validation = True
                        gw_state.strict_swiftc_chunk_limit = True
                        _http(bs, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-07T02:00:00Z")
                        _http(bs, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001"], "operator": "eval"}, now_iso="2026-12-07T02:01:00Z")
                        gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] = 88
                        gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] = 40
                        gw_state.riverb_stock[("RB_SOLO1", "RB_SKU_1001")]["qty"] = 40
                        gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"] = 40
                        gw_state.fault_rules["riverb_read_stock"] = [
                            {"match_key": "WH_SH1", "status": 502, "kind": "transient", "error": "ReadError: timed out", "remaining": 1},
                            {"match_key": "RB_SOLO1", "status": 403, "kind": "structural", "error": "请重新登录", "remaining": 5},
                        ]
                        gw_state.fault_rules["swiftc_bulk_read"] = [
                            {"match_key": "SC_S1", "status": 503, "kind": "transient", "error": "ConnectError: reset", "remaining": 1},
                        ]
                        gw_state.call_log.clear()
                        st, r = _http(bs, "POST", "/api/jobs/full_calibration/run", {"budget_sec": 30}, now_iso="2026-12-07T03:30:00Z")
                        assert st == 200
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == 88, "百川通道瞬断重读未重试成功"
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"] == 88, "捷通通道瞬断重读未重试成功"
                        assert gw_state.riverb_stock[("RB_SOLO1", "RB_SKU_1001")]["qty"] == 40, "鉴权失败却强写了旧值"
                        solo_calls = [c for c in gw_state.call_log if c["action"] == "riverb_read_stock" and c["payload"].get("warehouse_code") == "RB_SOLO1"]
                        assert len(solo_calls) == 1, f"非通道类 403 应零重试（仅 1 次调用），实为 {len(solo_calls)} 次"
                        st_ok = (r.get("data") or {}).get("stats") or {}
                        assert int(st_ok.get("rereadRetried", 0)) >= 2 and int(st_ok.get("rereadRetryOk", 0)) >= 2, f"缺少重读重试统计: {st_ok}"
                        gw_state.fault_rules.clear()
                        gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] = 10
                        _, rb = _http(bs, "POST", "/api/jobs/full_calibration/run", {"budget_sec": 0.0001}, now_iso="2026-12-07T03:35:00Z")
                        st_b = (rb.get("data") or {}).get("stats") or {}
                        assert st_b.get("budgetHit") is True and int(st_b.get("unrun", 0)) > 0, f"超小预算未置 budgetHit=True & unrun>0: {rb}"
                        return "reread_retry_and_budget_ok"
                    _run_check(a2_checks, "A2_08_inc05_reread_retry_and_budget", chk_a2_08)

                    # A2_09 INC-06: stats 跨轮不残留 budgetHit + OMNISYNC_ROLE=dev 全路径阻断外写
                    failed_tid_for_dev: str | None = None

                    def chk_a2_09():
                        nonlocal failed_tid_for_dev
                        _, _ = _http(bs, "POST", "/api/jobs/full_calibration/run", {"budget_sec": 60}, now_iso="2026-12-07T03:40:00Z")
                        _, ov = _http(bs, "GET", "/api/overview", now_iso="2026-12-07T03:41:00Z")
                        fc_stats = ((ov.get("data") or {}).get("jobs") or {}).get("full_calibration", {}).get("stats") or {}
                        assert fc_stats.get("budgetHit") is False, f"正常跑完后 budgetHit 依然残留 True: {fc_stats}"
                        # 预先制造一条 failed 任务与一条 queued 事件，测试 dev 实例在 calibration / broadcaster / retry 三条路径下均零真写！
                        gw_state.fault_rules["cloudx_delta_write"] = [{"status": 502, "error": "seed_fail_for_dev", "remaining": 1}]
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-DEV-SEED-1", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1001", "barcode": "BC1001", "biz_type": "ORDER_SALE", "change_qty": -2, "operator": "sys", "reason": "", "created_at": "2026-12-07T03:42:00Z"}
                        )
                        gw_state.now_iso = "2026-12-07T03:45:00Z"
                        _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-07T03:45:00Z")
                        _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-07T03:45:05Z")
                        gw_state.fault_rules.clear()
                        _, tq = _http(bs, "GET", "/api/tasks?type=broadcast&platform=cloudx&barcode=BC1001", now_iso="2026-12-07T03:45:10Z")
                        fts = [x for x in (tq.get("data", {}).get("items") or []) if int(x.get("failed_count", 0)) > 0]
                        if fts:
                            failed_tid_for_dev = fts[0]["task_id"]

                        # A2_10 也在 srv_s2 结束前执行：测试 HTTP 504（上游已真实落账但返回 504 回执未知）绝不双写！
                        def chk_a2_10():
                            # 先清回声
                            gw_state.now_iso = "2026-12-07T03:50:00Z"
                            _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-07T03:50:00Z")
                            _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-07T03:50:05Z")

                            q_cx0 = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"]
                            q_sc0 = gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"]
                            q_wh0 = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"]
                            gw_state.fault_rules["cloudx_delta_write"] = [
                                {"status": 504, "kind": "uncertain_receipt", "apply_before_error": True, "error": "504 Gateway Timeout: receipt uncertain", "remaining": 1}
                            ]
                            gw_state.fault_rules["swiftc_abs_write"] = [
                                {"status": 504, "kind": "uncertain_receipt", "apply_before_error": True, "error": "504 Gateway Timeout: receipt uncertain", "remaining": 1}
                            ]
                            gw_state.riverb_flows.append(
                                {"flow_id": "RB-504-UNC-1", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1001", "barcode": "BC1001", "biz_type": "ORDER_SALE", "change_qty": -4, "operator": "sys", "reason": "", "created_at": "2026-12-07T03:52:00Z"}
                            )
                            gw_state.now_iso = "2026-12-07T03:55:00Z"
                            _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-07T03:55:00Z")
                            _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-07T03:55:05Z")
                            gw_state.fault_rules.clear()

                            # 若记录为 failed 任务，调用 retry 验证重试阶段也须核对上游幂等，绝不二次扣减！
                            _, t_unc = _http(bs, "GET", "/api/tasks?type=broadcast&barcode=BC1001", now_iso="2026-12-07T03:55:10Z")
                            for ti in (t_unc.get("data", {}).get("items") or []):
                                if str(ti.get("created_at") or "") >= "2026-12-07T03:55:00Z" and int(ti.get("failed_count", 0)) > 0:
                                    _http(bs, "POST", f"/api/tasks/{ti['task_id']}/retry", {}, now_iso="2026-12-07T03:55:20Z")

                            # 再跑一轮 poll + broadcaster 验证无未收敛重发且无回声反噬
                            gw_state.now_iso = "2026-12-07T03:59:00Z"
                            _http(bs, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-07T03:59:00Z")
                            _http(bs, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-07T03:59:05Z")

                            assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"] == q_cx0 - 4, f"504 未知回执导致云象双写或漏写！期望 {q_cx0 - 4}，实为 {gw_state.cloudx_stock[('CX_S1', 'CX_SKU_1001')]['qty']}"
                            assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1001")]["qty"] == q_sc0 - 4, f"504 未知回执导致捷通双写或漏写！期望 {q_sc0 - 4}，实为 {gw_state.swiftc_stock[('SC_S1', 'SC_SKU_1001')]['qty']}"
                            assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == q_wh0 - 4, f"504 回声污染百川！期望 {q_wh0 - 4}，实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1001')]['qty']}"
                            return "504_uncertain_receipt_idempotent_ok"
                        _run_check(a2_checks, "A2_10_uncertain_write_receipt_504_idempotency", chk_a2_10)

                        # 为 dev 实例准备一条待广播流水
                        gw_state.cloudx_flows.append(
                            {"flow_id": "CX-DEV-TEST-FLOW", "store_code": "CX_S1", "sku_id": "CX_SKU_1001", "barcode": "BC1001", "operate_type": "SALE_OUT", "moving_cnt": 3, "remark": "", "operator": "sys", "created_at": "2026-12-07T04:01:00Z"}
                        )
                        return "stats_reset_ok"
                    ok_stats = _run_check(a2_checks, "A2_09_inc06_stats_clean_and_dev_role_all_paths", chk_a2_09)

                if ok_stats:
                    def chk_dev_role():
                        with BackendProc(final_dir, s2_db, gw_url, role="dev") as srv_dev:
                            bd = srv_dev.base_url
                            _, h = _http(bd, "GET", "/api/health")
                            _, ov = _http(bd, "GET", "/api/overview")
                            assert (h.get("data") or {}).get("role") == "dev", f"/api/health 未透出 dev: {h}"
                            assert (ov.get("data") or {}).get("role") == "dev", f"/api/overview 未透出 dev: {ov}"
                            gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] = 99
                            gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] = 10
                            gw_state.call_log.clear()
                            _http(bd, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-07T04:05:00Z")
                            _http(bd, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-07T04:05:05Z")
                            _http(bd, "POST", "/api/jobs/full_calibration/run", {}, now_iso="2026-12-07T04:05:10Z")
                            if failed_tid_for_dev:
                                _http(bd, "POST", f"/api/tasks/{failed_tid_for_dev}/retry", {}, now_iso="2026-12-07T04:05:15Z")
                            writes = [c for c in gw_state.call_log if c["action"].endswith("_write")]
                            assert not writes, f"OMNISYNC_ROLE=dev 下发生了真实平台写入！{writes}"
                        return "stats_reset_and_dev_all_paths_ok"
                    _run_check(a2_checks, "A2_09_inc06_stats_clean_and_dev_role_all_paths", chk_dev_role)
            except Exception as e:
                for cid in all_a2_ids:
                    if a2_checks[cid]["detail"] == "not_run":
                        a2_checks[cid] = {"passed": False, "detail": f"Stage2A boot/run error: {e}"}

            # =========================================================
            # PHASE 4: C1 高并发竞态、503 vs 504 混合恢复与 12 路全链路并发混沌风暴
            # =========================================================
            c1_db = str(Path(td) / "c1_reliability.db")
            gw_state.seed_default_dataset()
            gw_state.strict_riverb_validation = True
            gw_state.strict_swiftc_chunk_limit = True
            try:
                with BackendProc(final_dir, c1_db, gw_url) as srv_c:
                    bc = srv_c.base_url
                    _seed_standard_stores(bc, "2026-12-10T00:00:00Z")
                    _http(bc, "POST", "/api/jobs/mapping_rebuild/run", {}, now_iso="2026-12-10T02:00:00Z")
                    _http(bc, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002"], "operator": "eval"}, now_iso="2026-12-10T02:01:00Z")

                    # C1_01 18 路并发争抢基准店/门店修改/白名单/总览零 500 零基准店撕裂
                    def chk_c1_01():
                        def worker(idx: int) -> int:
                            if idx % 4 == 0:
                                st, _ = _http(bc, "POST", "/api/store-groups", {"store_code": f"RB_RACE_{idx}", "platform": "riverb", "store_name": f"并发{idx}", "is_base": True, "excluded": False}, now_iso="2026-12-10T03:00:00Z")
                                return st
                            if idx % 4 == 1:
                                st, _ = _http(bc, "PATCH", "/api/store-groups/RB_S1", {"store_name": f"万科1店-{idx}"}, now_iso="2026-12-10T03:00:00Z")
                                return st
                            if idx % 4 == 2:
                                st, _ = _http(bc, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002"], "operator": f"w{idx}"}, now_iso="2026-12-10T03:00:00Z")
                                return st
                            st, _ = _http(bc, "GET", "/api/overview", now_iso="2026-12-10T03:00:00Z")
                            return st

                        with ThreadPoolExecutor(max_workers=12) as ex:
                            codes = list(ex.map(worker, range(20)))
                        assert all(c < 500 for c in codes), f"并发请求出现 5xx/锁崩: {codes}"
                        _, gl = _http(bc, "GET", "/api/store-groups")
                        bases = [x for x in gl["data"]["items"] if x.get("is_base")]
                        assert len(bases) == 1, f"并发后基准店不唯一: {len(bases)}"
                        return "concurrent_api_ok"
                    _run_check(c1_checks, "C1_01_concurrent_store_and_allowlist", chk_c1_01)

                    # C1_02 乱序+重复流水重推幂等收敛
                    def chk_c1_02():
                        q0 = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"]
                        gw_state.swiftc_flows.extend([
                            {"flow_id": "IDEM-1", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001", "flow_type": 1, "change_num": -2, "pre_stock": 0, "stock": 0, "operator": "sys", "operator_uid": 1, "created_at": "2026-12-10T04:00:00Z"},
                            {"flow_id": "IDEM-1", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001", "flow_type": 1, "change_num": -2, "pre_stock": 0, "stock": 0, "operator": "sys", "operator_uid": 1, "created_at": "2026-12-10T04:00:00Z"},
                            {"flow_id": "IDEM-2", "store_code": "SC_S1", "sku_id": "SC_SKU_1001", "barcode": "BC1001", "flow_type": 2, "change_num": 1, "pre_stock": 0, "stock": 0, "operator": "sys", "operator_uid": 1, "created_at": "2026-12-10T03:58:00Z"},
                        ])
                        for m in (4, 6, 8, 10):
                            now_s = f"2026-12-10T04:{m:02d}:00Z"
                            gw_state.now_iso = now_s
                            _http(bc, "POST", "/api/jobs/poll_capture/run", {}, now_iso=now_s)
                            _http(bc, "POST", "/api/jobs/broadcaster/run", {}, now_iso=now_s)
                        assert gw_state.riverb_stock[("WH_SH1", "RB_SKU_1001")]["qty"] == q0 - 1, f"乱序重复重扫应净扣 1（{q0 - 1}），实为 {gw_state.riverb_stock[('WH_SH1', 'RB_SKU_1001')]['qty']}"
                        return "out_of_order_idempotent_ok"
                    _run_check(c1_checks, "C1_02_duplicate_out_of_order_poll_idempotent", chk_c1_02)

                    # C1_03 8 路并发同时触发 broadcaster 绝不双写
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

                        with ThreadPoolExecutor(max_workers=8) as ex:
                            codes = list(ex.map(fire, range(8)))
                        assert all(c < 500 for c in codes), f"并发 broadcaster 报错: {codes}"
                        got = gw_state.riverb_stock[("WH_SH1", "RB_SKU_1002")]["qty"]
                        assert got == q0 - 5, f"8 路并发 broadcaster 导致重复扣减！期望 {q0 - 5}，实为 {got}"
                        return "concurrent_broadcaster_exact_once"
                    _run_check(c1_checks, "C1_03_concurrent_broadcaster_no_double_write", chk_c1_03)

                    # C1_04 区分真未落账故障(503)与已落账未知回执(504)的混合重试恢复
                    def chk_c1_04():
                        gw_state.now_iso = "2026-12-10T05:55:00Z"
                        _http(bc, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-10T05:55:00Z")
                        _http(bc, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-10T05:55:05Z")

                        q_cx = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1002")]["qty"]
                        q_sc = gw_state.swiftc_stock[("SC_S1", "SC_SKU_1002")]["qty"]
                        # cloudx 504 已落账未知回执（重试或核对时绝不可二次累加扣减！），swiftc 503 未落账（重试须真补写）
                        gw_state.fault_rules["cloudx_delta_write"] = [{"status": 504, "apply_before_error": True, "kind": "uncertain_receipt", "error": "504 Gateway Timeout", "remaining": 1}]
                        gw_state.fault_rules["swiftc_abs_write"] = [{"status": 503, "apply_before_error": False, "error": "injected_503_not_applied", "remaining": 1}]
                        gw_state.riverb_flows.append(
                            {"flow_id": "RB-MIX-503-504", "warehouse_code": "RB_BASE", "sku_id": "RB_SKU_1002", "barcode": "BC1002", "biz_type": "ORDER_SALE", "change_qty": -4, "operator": "sys", "reason": "", "created_at": "2026-12-10T06:00:00Z"}
                        )
                        gw_state.now_iso = "2026-12-10T06:05:00Z"
                        _http(bc, "POST", "/api/jobs/poll_capture/run", {}, now_iso="2026-12-10T06:05:00Z")
                        _http(bc, "POST", "/api/jobs/broadcaster/run", {}, now_iso="2026-12-10T06:05:05Z")
                        assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1002")]["qty"] == q_cx - 4
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1002")]["qty"] == q_sc
                        gw_state.fault_rules.clear()

                        _, tq = _http(bc, "GET", "/api/tasks?type=broadcast&barcode=BC1002", now_iso="2026-12-10T06:05:10Z")
                        cand_tasks = [x for x in (tq.get("data", {}).get("items") or []) if str(x.get("created_at") or "") >= "2026-12-10T06:05:00Z" and int(x.get("failed_count", 0)) > 0]
                        assert cand_tasks, "503 未落账故障未生成可重试 failed 任务"
                        for ft in cand_tasks:
                            st_r, _ = _http(bc, f"POST", f"/api/tasks/{ft['task_id']}/retry", {}, now_iso="2026-12-10T06:06:00Z")
                            assert st_r == 200
                        assert gw_state.swiftc_stock[("SC_S1", "SC_SKU_1002")]["qty"] == q_sc - 4, "503 真失败任务重试后捷通未补齐 -4"
                        assert gw_state.cloudx_stock[("CX_S1", "CX_SKU_1002")]["qty"] == q_cx - 4, "504 已落账增量任务在重试恢复中被二次扣减！"
                        return "503_vs_504_recovery_ok"
                    _run_check(c1_checks, "C1_04_write_503_vs_504_receipt_recovery", chk_c1_04)

                    # C1_05 12 路混合并发混沌风暴（并发重试 + 并发轮询 + 并发广播 + 并发校准 + 并发改白名单 + 并发读总览）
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

                        # 同时往流水表加一条 BC1002 新销售，与 4 路并发 retry(BC1001) + 2 路 poll + 2 路 broadcaster + 2 路 calibration(仅校准 BC1002? 注意校准会对齐 BC1001！为精准断言 BC1001 并发 retry 次数，先把 RB_BASE 的 BC1001 对齐为 q_cx - 3！)
                        gw_state.riverb_stock[("RB_BASE", "RB_SKU_1001")]["qty"] = q_cx - 3
                        gw_state.cloudx_flows.append(
                            {"flow_id": "CX-STORM-BC2", "store_code": "CX_S1", "sku_id": "CX_SKU_1002", "barcode": "BC1002", "operate_type": "SALE_OUT", "moving_cnt": 2, "remark": "", "operator": "sys", "created_at": "2026-12-10T07:05:30Z"}
                        )
                        gw_state.now_iso = "2026-12-10T07:08:00Z"

                        def storm_op(idx: int) -> int:
                            now_s = "2026-12-10T07:08:00Z"
                            if idx in (0, 1, 2, 3):
                                st, _ = _http(bc, "POST", f"/api/tasks/{tid}/retry", {}, now_iso=now_s)
                                return st
                            if idx in (4, 5):
                                st, _ = _http(bc, "POST", "/api/jobs/poll_capture/run", {}, now_iso=now_s)
                                return st
                            if idx in (6, 7):
                                st, _ = _http(bc, "POST", "/api/jobs/broadcaster/run", {}, now_iso=now_s)
                                return st
                            if idx == 8:
                                st, _ = _http(bc, "POST", "/api/jobs/full_calibration/run", {"budget_sec": 20}, now_iso=now_s)
                                return st
                            if idx == 9:
                                st, _ = _http(bc, "PUT", "/api/write-allowlist", {"barcodes": ["BC1001", "BC1002"], "operator": "storm"}, now_iso=now_s)
                                return st
                            if idx == 10:
                                st, _ = _http(bc, "GET", "/api/overview", now_iso=now_s)
                                return st
                            st, _ = _http(bc, "GET", "/api/tasks?type=broadcast", now_iso=now_s)
                            return st

                        with ThreadPoolExecutor(max_workers=12) as ex:
                            codes = list(ex.map(storm_op, range(12)))
                        assert all(c < 500 for c in codes), f"12 路混合并发混沌风暴出现 5xx 崩溃/死锁: {codes}"

                        # 验证 tid 下的 retry 只真正扣减了一次（没有被 4 路并发 retry 扣成 q_cx - 12！）
                        got = gw_state.cloudx_stock[("CX_S1", "CX_SKU_1001")]["qty"]
                        assert got == q_cx - 3, f"混合并发风暴下 retry 发生双写或漂移！期望 {q_cx - 3}，实为 {got}"

                        # 验证任务头与明细计数仍保持全局自洽
                        _, t_chk = _http(bc, f"GET", f"/api/tasks/{tid}/items", now_iso="2026-12-10T07:09:00Z")
                        ti_rows = (t_chk.get("data") or {}).get("items") or []
                        _, t_all = _http(bc, "GET", "/api/tasks?type=broadcast&platform=cloudx", now_iso="2026-12-10T07:09:00Z")
                        th = [x for x in ((t_all.get("data") or {}).get("items") or []) if x["task_id"] == tid][0]
                        assert int(th["item_count"]) == len(ti_rows) and int(th["failed_count"]) == 0, f"风暴后任务头明细计数撕裂: header={th} items={len(ti_rows)}"
                        return "mixed_concurrent_chaos_storm_ok"
                    _run_check(c1_checks, "C1_05_mixed_concurrent_chaos_storm", chk_c1_05)
            except Exception as e:
                for cid in all_c1_ids:
                    if c1_checks[cid]["detail"] == "not_run":
                        c1_checks[cid] = {"passed": False, "detail": f"C1 boot/run error: {e}"}
    finally:
        _close_http_pool()
        gw_srv.shutdown()
        gw_srv.server_close()

    return {
        "A1_checks": a1_checks,
        "A2_checks": a2_checks,
        "A3_checks": a3_checks,
        "C1_checks": c1_checks,
        "regressions_count": regressions,
    }
