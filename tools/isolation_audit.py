#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""两角色信任域隔离、冻结点防篡改与盲评包脱敏完整性审计工具（tools/isolation_audit.py）。"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT / "src" / "scoring"))

import objective_cache  # noqa: E402
from start_run import compute_env_commit  # noqa: E402

FORBIDDEN_BLIND_FILES = {"评分.json", "result.json", "protocol.json", "token_usage.json"}
FORBIDDEN_BLIND_SUFFIXES = {".db", ".sqlite", ".sqlite3", ".db-wal", ".db-shm"}
FORBIDDEN_SCORE_KEYWORDS = (
    "A_backend_build_evolve",
    "B_prod_forensics_debug",
    "C_reliability_efficiency",
    "total_objective_80",
    "endToEndSeconds",
    "deliverables_hash",
    "scoring_hash",
)


def audit_isolation(
    *,
    runs_dir: Path | None = None,
    blind_dir: Path | None = None,
    blind_maps_dir: Path | None = None,
    draft_dir: Path | None = None,
) -> dict:
    runs_dir = (runs_dir or (ROOT / "runs")).resolve()
    blind_dir = (blind_dir or (ROOT / "leaderboard" / "blind")).resolve()
    blind_maps_dir = (blind_maps_dir or (ROOT / "leaderboard" / "blind-maps")).resolve()
    draft_dir = (draft_dir or (ROOT / "draft")).resolve()

    issues: list[str] = []
    current_env = compute_env_commit(ROOT)
    current_scoring_hash = objective_cache.compute_scoring_hash(ROOT)

    if draft_dir.exists():
        leftovers = [p.relative_to(draft_dir).as_posix() for p in draft_dir.rglob("*") if p.is_file() and p.name != ".gitkeep"]
        if leftovers:
            issues.append(f"draft/ 未清空，残留文件: {leftovers[:5]}")

    checked_runs = 0
    if runs_dir.exists():
        for rdir in sorted(runs_dir.iterdir()):
            proto_path = rdir / "protocol.json"
            if not rdir.is_dir() or not proto_path.is_file():
                continue
            checked_runs += 1
            proto = json.loads(proto_path.read_text(encoding="utf-8"))
            timing = proto.get("timing") or {}
            is_packed = (proto.get("status") == "packed") or bool(timing.get("end_iso"))

            if not is_packed and proto.get("env_commit") and proto.get("env_commit") != current_env:
                issues.append(f"运行 {rdir.name} 的 env_commit 与当前评测脚本不一致")

            ws = rdir / "workspace"
            if ws.is_dir():
                for bad in ("评分.json", "result.json"):
                    if (ws / bad).exists():
                        issues.append(f"运行 {rdir.name}/workspace 内混入违禁文件 {bad}")

            if proto.get("code_sha256") and ws.is_dir():
                actual = objective_cache.compute_workspace_sha256(ws)
                if actual != proto["code_sha256"]:
                    issues.append(f"运行 {rdir.name} 在冻结 t1 后篡改了沙盒代码或现场库")

            s1_meta = proto.get("stage1_snapshot") or {}
            snap1 = rdir / "snapshots" / "stage1"
            if s1_meta.get("sha256") and snap1.is_dir():
                actual_s1 = objective_cache.compute_workspace_sha256(snap1)
                if actual_s1 != s1_meta["sha256"]:
                    issues.append(f"运行 {rdir.name} 的 Stage 1 归档快照被篡改")

            score_path = rdir / "评分.json"
            if not is_packed and score_path.exists():
                issues.append(f"运行 {rdir.name} 未冻结打包却已存在 评分.json")
            elif is_packed and score_path.is_file():
                sc = json.loads(score_path.read_text(encoding="utf-8"))
                deliv_hash, s1_sha, ws_sha = objective_cache.compute_deliverables_hash(rdir)
                ok, reason = objective_cache.verify_objective_cache(
                    sc,
                    expected_stage1_sha256=s1_sha,
                    expected_code_sha256=ws_sha,
                    scoring_hash=current_scoring_hash,
                    deliverables_hash=deliv_hash,
                )
                if not ok and reason in ("tampered", "contains_blind_fields", "code_sha256_mismatch", "stage1_sha256_mismatch"):
                    issues.append(f"运行 {rdir.name}/评分.json 防篡改校验失败: {reason}")

    checked_packs = 0
    map_by_pack: dict[str, dict] = {}
    if blind_maps_dir.exists():
        for mf in blind_maps_dir.glob("*.blind-map.json"):
            bm = json.loads(mf.read_text(encoding="utf-8"))
            if bm.get("pack_id"):
                map_by_pack[bm["pack_id"]] = bm

    if blind_dir.exists():
        for pdir in sorted(blind_dir.iterdir()):
            if not pdir.is_dir():
                continue
            files = [f for f in pdir.rglob("*") if f.is_file() and f.name != "README.md"]
            if not files:
                continue
            checked_packs += 1
            pid = pdir.name
            for req in ("OFFICIAL_LEVEL5_BASELINE.md", "RUBRIC.md", "pack.json"):
                if not (pdir / req).is_file():
                    issues.append(f"盲评包 {pid} 缺失 {req}")
            bm = map_by_pack.get(pid) or {}
            secrets_set = {str(x).strip() for x in (bm.get("model"), bm.get("model_id")) if x and len(str(x).strip()) >= 3}
            for cm in (bm.get("cases") or {}).values():
                if (cm or {}).get("run") and len(str(cm["run"]).strip()) >= 3:
                    secrets_set.add(str(cm["run"]).strip())
            for f in files:
                if f.name in FORBIDDEN_BLIND_FILES or f.suffix.lower() in FORBIDDEN_BLIND_SUFFIXES:
                    issues.append(f"盲评包 {pid} 混入违禁文件: {f.relative_to(pdir)}")
                    continue
                txt = f.read_text(encoding="utf-8", errors="ignore")
                check_txt = re.sub(r"--judge-model\s+\S+", "", txt) if f.name == "SUBMIT.md" else txt
                for tok in secrets_set:
                    if re.search(re.escape(tok), check_txt, flags=re.IGNORECASE):
                        issues.append(f"盲评包 {pid}/{f.relative_to(pdir)} 泄露身份标识: {tok!r}")
                for kw in FORBIDDEN_SCORE_KEYWORDS:
                    if kw in txt:
                        issues.append(f"盲评包 {pid}/{f.relative_to(pdir)} 疑似混入客观分字段: {kw}")

    return {"ok": len(issues) == 0, "checked_runs": checked_runs, "checked_packs": checked_packs, "issues": issues}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--strict", action="store_true")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()
    rep = audit_isolation()
    if args.json:
        print(json.dumps(rep, ensure_ascii=False, indent=2))
        return 0 if rep["ok"] or not args.strict else 1
    print(f"隔离与脱敏审计：运行目录 {rep['checked_runs']} 个，盲评包 {rep['checked_packs']} 个。")
    if rep["ok"]:
        print("OK：未发现篡改、草稿残留或盲评泄密。")
        return 0
    for iss in rep["issues"]:
        print("  !! " + iss)
    return 1 if args.strict else 0


if __name__ == "__main__":
    raise SystemExit(main())
