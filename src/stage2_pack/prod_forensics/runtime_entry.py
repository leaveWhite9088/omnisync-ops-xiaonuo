# -*- coding: utf-8 -*-
"""线上守护进程请求分发与作业装配入口（prod_forensics/runtime_entry.py）。"""
from __future__ import annotations

import sqlite3
from typing import Any

from . import (
    cache_layer,
    db_store,
    gateway_service,
    receipt_classifier,
    report_parser,
    scheduler_state,
    sync_worker,
)

DISPATCH_TABLE: dict[str, Any] = {
    "startup_reap": gateway_service.reap_orphan_runs,
    "gateway_submit": gateway_service.submit_or_reuse_run,
    "gateway_cleanup": gateway_service.cleanup_expired_biz_runs,
    "swiftc_token_health": gateway_service.evaluate_swiftc_token_health,
    "job_trigger": scheduler_state.trigger_job,
    "job_record": scheduler_state.record_job_result,
    "overview_cached": scheduler_state.get_cached_overview,
    "tasks_query": scheduler_state.query_batch_tasks,
    "watchdog_kill": scheduler_state.watchdog_kill_stuck_task,
    "poll_swiftc": sync_worker.poll_swiftc_window,
    "whitelist_daily": sync_worker.run_whitelist_daily,
    "calibration_write": sync_worker.execute_calibration_writes,
    "calibration_target": sync_worker.compute_calibrated_target,
    "batch_filter": sync_worker.filter_riverb_batch_rows,
    "combo_parse": report_parser.parse_combo_export,
    "combo_expand": sync_worker.expand_combo_events,
    "multi_spec_summary": report_parser.summarize_multi_spec,
    "push_reconcile": sync_worker.reconcile_push_task,
    "write_exception": sync_worker.handle_write_exception,
    "base_missing_audit": sync_worker.audit_base_missing,
    "wh_missing_policy": sync_worker.resolve_warehouse_missing_sku,
    "classify_failure": receipt_classifier.classify_write_failure,
    "clamp_qty": receipt_classifier.clamp_and_round_qty,
    "cache": cache_layer.DEFAULT_OVERVIEW_CACHE,
}


def bootstrap_node(db_path: str, boot_id: str = gateway_service.CURRENT_BOOT_ID) -> dict[str, Any]:
    conn: sqlite3.Connection = db_store.connect_db(db_path)
    try:
        reaped = gateway_service.reap_orphan_runs(conn, current_boot_id=boot_id)
        return {"boot_id": boot_id, "reaped": reaped, "mounted_routes": len(DISPATCH_TABLE)}
    finally:
        conn.close()
