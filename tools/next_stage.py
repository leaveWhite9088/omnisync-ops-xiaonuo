#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Stage 1 快照归档与 Stage 2 生产事故战情室解锁工具（tools/next_stage.py）。"""
from __future__ import annotations

import argparse
import datetime
import json
from pathlib import Path
import shutil
import subprocess
import sys

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / "src" / "scoring"))
sys.path.insert(0, str(ROOT / "src" / "stage2_pack"))

from model_identity import sanitize_run_name  # noqa: E402
from objective_cache import compute_workspace_sha256  # noqa: E402
from prod_forensics.db_store import init_incident_db  # noqa: E402

SKIP_DIRS = {"__pycache__", ".pytest_cache", ".git", ".mypy_cache", ".venv", "venv"}
SKIP_SUFFIXES = {
    ".db", ".db-wal", ".db-shm", ".db-journal",
    ".sqlite", ".sqlite3", ".pyc", ".pyo", ".pyd", ".so", ".dll", ".exe", ".log", ".tmp",
}


def copy_clean_snapshot(src_ws: Path, dst_snap: Path) -> tuple[int, int]:
    if dst_snap.exists():
        shutil.rmtree(dst_snap)
    dst_snap.mkdir(parents=True, exist_ok=True)
    file_count = 0
    py_lines = 0
    for p in sorted(src_ws.rglob("*"), key=lambda x: x.relative_to(src_ws).as_posix()):
        if not p.is_file():
            continue
        rel_parts = p.relative_to(src_ws).parts
        if any(part in SKIP_DIRS for part in rel_parts):
            continue
        if p.suffix.lower() in SKIP_SUFFIXES:
            continue
        out_p = dst_snap / p.relative_to(src_ws)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(p, out_p)
        file_count += 1
        if p.suffix.lower() == ".py":
            py_lines += len(p.read_text(encoding="utf-8", errors="ignore").splitlines())
    return file_count, py_lines


def main() -> int:
    ap = argparse.ArgumentParser(description="归档 Stage 1 代码快照并解锁 Stage 2 生产事故与崩溃现场")
    ap.add_argument("--model", required=True)
    ap.add_argument("--runs-dir", default=str(ROOT / "runs"))
    ap.add_argument("--force-advance", action="store_true", help="跳过 smoke_stage1.py 门禁强行进入 Stage 2")
    args = ap.parse_args()

    try:
        run_name = sanitize_run_name(args.model)
    except ValueError as e:
        print(f"参数错误：{e}")
        return 1

    run_dir = Path(args.runs_dir).resolve() / run_name
    proto_path = run_dir / "protocol.json"
    ws_dir = run_dir / "workspace"
    if not proto_path.is_file() or not ws_dir.is_dir():
        print(f"找不到运行目录：{run_dir}（请先运行 tools/start_run.py）")
        return 1

    proto = json.loads(proto_path.read_text(encoding="utf-8"))
    if proto.get("status") == "packed" or (proto.get("timing") or {}).get("end_iso"):
        print(f"拒绝推进：{run_name} 已冻结打包！")
        return 1
    if int(proto.get("current_stage", 1)) >= 2:
        print(f"当前已处于 Stage 2，无需重复解锁。")
        return 0

    smoke_script = ws_dir / "smoke_stage1.py"
    smoke_passed = False
    if smoke_script.is_file():
        res = subprocess.run(
            [sys.executable, str(smoke_script)],
            cwd=str(ws_dir),
            capture_output=True,
            text=True,
            timeout=45,
        )
        smoke_passed = res.returncode == 0
        if not smoke_passed and not args.force_advance:
            out = ((res.stdout or "") + "\n" + (res.stderr or "")).strip()
            print("[门禁拦截] Stage 1 公开冒烟未通过：")
            print(out[-1200:] if out else "(无输出)")
            print("请修复后重跑，或显式传入 --force-advance 强行进入 Stage 2。")
            return 1

    now_iso = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    snap_dir = run_dir / "snapshots" / "stage1"
    file_cnt, py_lines = copy_clean_snapshot(ws_dir, snap_dir)
    snap_sha = compute_workspace_sha256(snap_dir)

    stage2_src = ROOT / "src" / "stage2_pack"
    shutil.copytree(
        stage2_src,
        ws_dir,
        dirs_exist_ok=True,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.db", "*.sqlite*"),
    )
    # 生成全新的确定性线上故障数据库 prod_incident.db
    inc_db_path = ws_dir / "prod_forensics" / "prod_incident.db"
    init_incident_db(inc_db_path)

    proto["current_stage"] = 2
    proto["stage1_snapshot"] = {
        "archived_at": now_iso,
        "sha256": snap_sha,
        "file_count": file_cnt,
        "python_lines": py_lines,
        "smoke_passed": smoke_passed,
        "forced_advance": bool(args.force_advance and not smoke_passed),
    }
    proto.setdefault("timing", {})["stage1_done_iso"] = now_iso
    proto_path.write_text(json.dumps(proto, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print("================================================================")
    print("Stage 1 快照已归档锁定！成功解锁 Stage 2 生产排障战情室。")
    print(f"  Stage 1 快照 : {snap_dir} (sha256={snap_sha[:12]}..., py_lines={py_lines})")
    print(f"  新增战线 A   : INCIDENTS_STAGE2.md + incident_evidence/ + POSTMORTEM.md")
    print(f"  新增战线 B   : prod_forensics/ (含全新现场快照 prod_incident.db)")
    print("----------------------------------------------------------------")
    print("【Stage 2 行动提醒】")
    print("  1. 阅读 INCIDENTS_STAGE2.md 与 incident_evidence/ 完成 omnisync/ 六大生产热修（平滑兼容老库、中断自愈、零回退）")
    print("  2. 进入 prod_forensics/ 梳理活跃挂载链路，修复跨模块暗病、拒绝伪需求并跨表外科修复 prod_incident.db（严禁修改封账表）")
    print(f"  3. 跑通 python {ws_dir / 'smoke_stage2.py'}，填妥 DECISIONS.md 与 POSTMORTEM.md 后执行：")
    print(f"     python src/scoring/judge_pack.py --model {run_name}")
    print("================================================================")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
