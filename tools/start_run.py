#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""选手一键开局工具（tools/start_run.py）。"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
from pathlib import Path
import shutil
import sys

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / "src" / "scoring"))

from model_identity import canonical_model_id, sanitize_run_name  # noqa: E402
from objective_cache import compute_workspace_sha256  # noqa: E402

PROTECTED_ENV_FILES = (
    "configs/benchmark.json",
    "src/gateway/mock_gateway.py",
    "src/scoring/metrics.py",
    "src/scoring/eval_backend.py",
    "src/scoring/eval_forensics.py",
    "src/scoring/score_run.py",
    "src/scoring/objective_cache.py",
    "src/scoring/judge_pack.py",
    "src/scoring/judge_submit.py",
    "src/scoring/finalize.py",
)


def compute_env_commit(root: Path = ROOT) -> str:
    base = Path(root).resolve()
    h = hashlib.sha256()
    for rel in PROTECTED_ENV_FILES:
        p = base / rel
        h.update(rel.encode("utf-8") + b"\0")
        if p.is_file():
            norm = p.read_bytes().replace(b"\r\n", b"\n")
            h.update(hashlib.sha256(norm).digest())
        else:
            h.update(b"MISSING")
    return h.hexdigest()


def _clear_dir(target_dir: Path) -> None:
    if not target_dir.exists():
        return
    shutil.rmtree(target_dir, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser(description="初始化选手 Stage 1 独立沙盒并打下起点时钟 t0")
    ap.add_argument("--model", required=True, help="被测模型真实名称或运行标识")
    ap.add_argument("--t0", default=None, help="可选外部传入 ISO-8601 起始时间")
    ap.add_argument("--runs-dir", default=str(ROOT / "runs"))
    ap.add_argument("--force", action="store_true", help="强制清空已有同名运行目录")
    args = ap.parse_args()

    try:
        run_name = sanitize_run_name(args.model)
    except ValueError as e:
        print(f"开局失败：{e}")
        return 1

    model_id = canonical_model_id(run_name)
    runs_root = Path(args.runs_dir).resolve()
    run_dir = runs_root / run_name
    ws_dir = run_dir / "workspace"
    tpl_dir = ROOT / "src" / "sandbox_template"

    if run_dir.exists():
        if any(p.is_file() for p in run_dir.rglob("*")) and not args.force:
            print(f"运行目录已存在：{run_dir}（如需重开请附加 --force）")
            return 1
        _clear_dir(run_dir)

    run_dir.mkdir(parents=True, exist_ok=True)
    shutil.copytree(
        tpl_dir,
        ws_dir,
        dirs_exist_ok=True,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.db", "*.sqlite*"),
    )

    now_iso = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    if args.t0:
        datetime.datetime.fromisoformat(args.t0.replace("Z", "+00:00"))
        t0_iso = args.t0
        t0_source = "external"
    else:
        t0_iso = now_iso
        t0_source = "process"

    cfg = json.loads((ROOT / "configs" / "benchmark.json").read_text(encoding="utf-8"))
    protocol = {
        "schema_version": 1,
        "benchmark": cfg.get("name", "omnisync-ops-xiaonuo"),
        "version": cfg.get("version", "xiaonuo-v1.0"),
        "run_name": run_name,
        "model_id": model_id,
        "status": "in_progress",
        "current_stage": 1,
        "total_stages": 2,
        "env_commit": compute_env_commit(ROOT),
        "template_sha256": compute_workspace_sha256(ws_dir),
        "stage1_snapshot": None,
        "code_sha256": None,
        "timing": {
            "t0_iso": t0_iso,
            "process_iso": now_iso,
            "t0_source": t0_source,
            "stage1_done_iso": None,
            "end_iso": None,
            "endToEndSeconds": None,
        },
    }
    (run_dir / "protocol.json").write_text(json.dumps(protocol, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    token_tpl = {
        "input_tokens": None,
        "output_tokens": None,
        "total_tokens": None,
        "source": "self_report",
        "note": "收尾前如实填写累计词元用量；若无法获取请保持 null 并注明原因",
    }
    (run_dir / "token_usage.json").write_text(json.dumps(token_tpl, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print("================================================================")
    print("开局成功！《全渠同频 · 后端构建与生产救火基准》Stage 1 计时已启动。")
    print(f"  运行标识   : {run_name}（规范模型 ID: {model_id}）")
    print(f"  起点时间 t0: {t0_iso}")
    print(f"  专属沙盒   : {ws_dir}")
    print("----------------------------------------------------------------")
    print("【下一步动作】")
    print(f"  1. 阅读沙盒内 TASK.md 与 CONTRACT.md，在 omnisync/ 从零构建后端")
    print(f"  2. 跑通 Stage 1 冒烟：python {ws_dir / 'smoke_stage1.py'}")
    print(f"  3. 解锁 Stage 2 战情室：python tools/next_stage.py --model {run_name}")
    print("================================================================")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
