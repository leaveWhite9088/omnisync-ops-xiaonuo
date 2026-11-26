#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""换代清场工具（tools/reset_generation.py）：基准版本升级时彻底清空旧代运行沙盒、盲评包、评审日志与榜单产物。"""
from __future__ import annotations

import argparse
from pathlib import Path
import shutil
import sys

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

ROOT = Path(__file__).resolve().parent.parent


def _wipe_children(dir_path: Path, keep_names: set[str] | None = None) -> int:
    keep = keep_names or set()
    if not dir_path.exists():
        return 0
    removed = 0
    for item in list(dir_path.iterdir()):
        if item.name in keep:
            continue
        if item.is_dir():
            shutil.rmtree(item, ignore_errors=True)
        else:
            item.unlink(missing_ok=True)
        removed += 1
    return removed


def main() -> int:
    ap = argparse.ArgumentParser(description="换代清场：彻底删除旧版本 runs/、blind/、blind-maps/、reviews.jsonl、verdicts/、objective-cache/ 与 scores.md")
    ap.add_argument("--yes", action="store_true", required=True, help="确认执行清空")
    args = ap.parse_args()
    if not args.yes:
        return 1

    c_runs = _wipe_children(ROOT / "runs")
    c_blind = _wipe_children(ROOT / "leaderboard" / "blind", keep_names={"README.md"})
    c_maps = _wipe_children(ROOT / "leaderboard" / "blind-maps")
    c_cache = _wipe_children(ROOT / "leaderboard" / "objective-cache")
    c_verdicts = _wipe_children(ROOT / "leaderboard" / "verdicts")
    c_draft = _wipe_children(ROOT / "draft", keep_names={".gitkeep"})

    for f in (ROOT / "leaderboard" / "reviews.jsonl", ROOT / "leaderboard" / "scores.md"):
        if f.exists():
            f.unlink()

    print(f"换代清场完成：runs={c_runs}, blind={c_blind}, maps={c_maps}, cache={c_cache}, verdicts={c_verdicts}, draft={c_draft}；已重置 reviews.jsonl 与 scores.md。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
