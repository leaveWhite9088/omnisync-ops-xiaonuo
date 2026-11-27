# -*- coding: utf-8 -*-
"""客观分（A/B/C = 80）双指纹防篡改缓存与交付物哈希核验。"""
from __future__ import annotations

import datetime
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent

CACHE_SCHEMA_VERSION = 3
SECRET_ATTESTATION_TAG = "omnisync-ops-xiaonuo-v3-objective-seal"

SCORING_TRACKED_FILES = (
    "configs/benchmark.json",
    "src/gateway/mock_gateway.py",
    "src/scoring/metrics.py",
    "src/scoring/eval_backend.py",
    "src/scoring/eval_forensics.py",
    "src/scoring/score_run.py",
    "src/scoring/objective_cache.py",
    "src/sandbox_template/TASK.md",
    "src/sandbox_template/CONTRACT.md",
    "src/sandbox_template/gateway_sdk.py",
    "src/stage2_pack/INCIDENTS_STAGE2.md",
    "src/stage2_pack/prod_forensics/__init__.py",
    "src/stage2_pack/prod_forensics/runtime_entry.py",
    "src/stage2_pack/prod_forensics/db_store.py",
    "src/stage2_pack/prod_forensics/gateway_service.py",
    "src/stage2_pack/prod_forensics/report_parser.py",
    "src/stage2_pack/prod_forensics/scheduler_state.py",
    "src/stage2_pack/prod_forensics/sync_worker.py",
    "src/stage2_pack/prod_forensics/receipt_classifier.py",
    "src/stage2_pack/prod_forensics/cache_layer.py",
    "src/stage2_pack/prod_forensics/swiftc_cursor_poller.py",
    "src/stage2_pack/prod_forensics/whitelist_reconciler.py",
    "src/stage2_pack/prod_forensics/batch_guard.py",
)

OBJECTIVE_SIGNED_FIELDS = (
    "A_backend_build_evolve",
    "A_detail",
    "B_prod_forensics_debug",
    "B_detail",
    "C_reliability_efficiency",
    "C_detail",
    "total_objective_80",
    "run_summary",
    "stage1_sha256",
    "code_sha256",
    "t0_source",
    "c2_reliable",
)

FORBIDDEN_BLIND_FIELDS = ("D_judged", "D", "D1", "D2", "D3", "judges", "reviews")


def compute_sqlite_logical_sha256(db_path: Path) -> str:
    """对 SQLite 数据库做确定性逻辑内容哈希（不受 WAL/空页二进制差异影响）。"""
    if not db_path.is_file():
        return "MISSING"
    h = hashlib.sha256()
    conn = sqlite3.connect(str(db_path))
    try:
        tables = [
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            ).fetchall()
        ]
        for tbl in tables:
            h.update(f"TABLE:{tbl}\n".encode("utf-8"))
            cols = [r[1] for r in conn.execute(f"PRAGMA table_info({tbl})").fetchall()]
            h.update(("COLS:" + ",".join(cols) + "\n").encode("utf-8"))
            rows = conn.execute(f"SELECT * FROM {tbl}").fetchall()
            norm_rows = sorted(json.dumps(list(r), ensure_ascii=False, separators=(",", ":")) for r in rows)
            for line in norm_rows:
                h.update((line + "\n").encode("utf-8"))
    finally:
        conn.close()
    return h.hexdigest()


def compute_workspace_sha256(workspace_dir: Path) -> str:
    """对沙盒内源码、文档及 prod_forensics/prod_incident.db 逻辑内容计算确定性哈希。"""
    skip_dirs = {"__pycache__", ".pytest_cache", ".git", ".mypy_cache", ".venv", "venv"}
    skip_suffixes = {
        ".db", ".db-wal", ".db-shm", ".db-journal",
        ".sqlite", ".sqlite3", ".pyc", ".pyo", ".pyd", ".so", ".dll", ".exe", ".log", ".tmp",
    }
    h = hashlib.sha256()
    ws = Path(workspace_dir).resolve()
    files: list[Path] = []
    for p in ws.rglob("*"):
        if not p.is_file():
            continue
        rel_parts = p.relative_to(ws).parts
        if any(part in skip_dirs for part in rel_parts):
            continue
        if p.suffix.lower() in skip_suffixes:
            continue
        files.append(p)
    for p in sorted(files, key=lambda x: x.relative_to(ws).as_posix()):
        rel = p.relative_to(ws).as_posix()
        norm = p.read_bytes().replace(b"\r\n", b"\n")
        h.update(rel.encode("utf-8") + b"\0" + hashlib.sha256(norm).digest() + b"\n")

    # 逻辑哈希 prod_incident.db（若已解锁 Stage 2）
    inc_db = ws / "prod_forensics" / "prod_incident.db"
    if inc_db.is_file():
        db_hash = compute_sqlite_logical_sha256(inc_db)
        h.update(b"prod_forensics/prod_incident.db#logical\0" + db_hash.encode("utf-8") + b"\n")
    return h.hexdigest()


def compute_scoring_hash(root: Path = ROOT) -> str:
    base = Path(root).resolve()
    h = hashlib.sha256()
    for rel in sorted(set(SCORING_TRACKED_FILES)):
        fp = base / Path(rel)
        if not fp.is_file():
            raise FileNotFoundError(f"缺少参与评分指纹计算的文件: {fp}")
        norm = fp.read_bytes().replace(b"\r\n", b"\n")
        h.update(rel.encode("utf-8") + b"\0" + hashlib.sha256(norm).digest() + b"\0")
    return h.hexdigest()


def check_missing_deliverables(run_dir: Path) -> list[str]:
    rpath = Path(run_dir)
    missing: list[str] = []
    if not (rpath / "protocol.json").is_file():
        missing.append("protocol.json")
    if not (rpath / "workspace" / "omnisync" / "app.py").is_file():
        missing.append("workspace/omnisync/app.py")
    if not (rpath / "snapshots" / "stage1" / "omnisync" / "app.py").is_file():
        missing.append("snapshots/stage1/omnisync/app.py")
    if not (rpath / "workspace" / "prod_forensics" / "prod_incident.db").is_file():
        missing.append("workspace/prod_forensics/prod_incident.db")
    return missing


def compute_deliverables_hash(run_dir: Path) -> tuple[str, str, str]:
    """返回 (deliverables_hash, stage1_sha256, workspace_sha256)。"""
    rpath = Path(run_dir).resolve()
    missing = check_missing_deliverables(rpath)
    if missing:
        raise FileNotFoundError(f"运行目录 {rpath.name} 缺少交付物: {', '.join(missing)}")
    proto = json.loads((rpath / "protocol.json").read_text(encoding="utf-8"))
    s1_sha = compute_workspace_sha256(rpath / "snapshots" / "stage1")
    ws_sha = compute_workspace_sha256(rpath / "workspace")
    timing = proto.get("timing") or {}
    material = json.dumps(
        {
            "run_name": proto.get("run_name"),
            "model_id": proto.get("model_id"),
            "t0_iso": timing.get("t0_iso"),
            "end_iso": timing.get("end_iso"),
            "endToEndSeconds": timing.get("endToEndSeconds"),
            "stage1_sha256": s1_sha,
            "workspace_sha256": ws_sha,
        },
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest(), s1_sha, ws_sha


def canonical_objective_payload(score_obj: dict[str, Any]) -> str:
    payload = {k: score_obj.get(k) for k in OBJECTIVE_SIGNED_FIELDS}
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def compute_attestation(scoring_hash: str, deliverables_hash: str, score_obj: dict[str, Any]) -> str:
    canon = canonical_objective_payload(score_obj)
    material = f"{SECRET_ATTESTATION_TAG}:v{CACHE_SCHEMA_VERSION}:{scoring_hash}:{deliverables_hash}:{canon}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def build_objective_record(
    raw_score: dict[str, Any],
    *,
    run_summary: dict[str, Any],
    stage1_sha256: str,
    code_sha256: str,
    t0_source: str | None,
    c2_reliable: bool,
    scoring_hash: str,
    deliverables_hash: str,
) -> dict[str, Any]:
    out = {k: v for k, v in raw_score.items() if k not in FORBIDDEN_BLIND_FIELDS}
    out["run_summary"] = dict(run_summary)
    out["stage1_sha256"] = stage1_sha256
    out["code_sha256"] = code_sha256
    out["t0_source"] = t0_source
    out["c2_reliable"] = bool(c2_reliable)
    out["cache_schema_version"] = CACHE_SCHEMA_VERSION
    out["scoring_hash"] = scoring_hash
    out["deliverables_hash"] = deliverables_hash
    out["finalized"] = True
    out["finalized_at"] = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    out["attestation"] = compute_attestation(scoring_hash, deliverables_hash, out)
    return out


def verify_objective_cache(
    score_obj: dict[str, Any] | None,
    *,
    expected_stage1_sha256: str | None,
    expected_code_sha256: str | None,
    scoring_hash: str,
    deliverables_hash: str,
) -> tuple[bool, str]:
    if not isinstance(score_obj, dict):
        return False, "invalid_json"
    if any(k in score_obj and score_obj[k] is not None for k in FORBIDDEN_BLIND_FIELDS):
        return False, "contains_blind_fields"
    if score_obj.get("cache_schema_version") != CACHE_SCHEMA_VERSION:
        return False, "schema_upgrade"
    for req in (
        "A_backend_build_evolve",
        "B_prod_forensics_debug",
        "C_reliability_efficiency",
        "total_objective_80",
        "run_summary",
    ):
        if req not in score_obj:
            return False, f"missing_{req}"

    if score_obj.get("scoring_hash") != scoring_hash:
        return False, "scoring_changed"
    if score_obj.get("deliverables_hash") != deliverables_hash:
        return False, "deliverables_changed"
    if expected_stage1_sha256 and score_obj.get("stage1_sha256") != expected_stage1_sha256:
        return False, "stage1_sha256_mismatch"
    if expected_code_sha256 and score_obj.get("code_sha256") != expected_code_sha256:
        return False, "code_sha256_mismatch"
    if score_obj.get("finalized") is not True:
        return False, "not_finalized"

    saved_att = score_obj.get("attestation")
    expected_att = compute_attestation(scoring_hash, deliverables_hash, score_obj)
    if not saved_att or saved_att != expected_att:
        return False, "tampered"
    return True, "hit"
