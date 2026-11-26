#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""C2 端到端墙钟时间重叠审计工具（tools/timing_audit.py）。"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
from pathlib import Path
import sys

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src" / "scoring"))
from model_identity import canonical_model_id  # noqa: E402


def epoch(iso: str | None) -> float | None:
    if not iso:
        return None
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def collect(root: Path) -> list[dict]:
    if not root.exists():
        return []
    dirs = [root] if (root / "protocol.json").is_file() else [p for p in sorted(root.iterdir()) if p.is_dir() and (p / "protocol.json").is_file()]
    rows = []
    for d in dirs:
        proto = json.loads((d / "protocol.json").read_text(encoding="utf-8"))
        t = proto.get("timing") or {}
        s = epoch(t.get("t0_iso")) or epoch(t.get("process_iso"))
        e = epoch(t.get("end_iso"))
        if s is None or e is None:
            continue
        rows.append({"name": d.name, "model": canonical_model_id(proto.get("model_id") or d.name), "start": s, "end": e, "e2e_min": round((e - s) / 60.0, 2), "overlaps": []})
    for a in rows:
        for b in rows:
            if a is b or a["model"] != b["model"]:
                continue
            if max(a["start"], b["start"]) < min(a["end"], b["end"]):
                a["overlaps"].append(b["name"])
    return rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("runs_dir", nargs="?", default=str(ROOT / "runs"))
    ap.add_argument("--strict", action="store_true")
    args = ap.parse_args()
    rows = collect(Path(args.runs_dir))
    bad = [r for r in rows if r["overlaps"]]
    for r in rows:
        ov = ("[OVERLAP] " + ", ".join(r["overlaps"])) if r["overlaps"] else "-"
        print(f"{r['name']:36} {r['e2e_min']:7.2f}m  {ov}")
    if bad:
        print("警告：检测到同模型时间重叠！")
        return 1 if args.strict else 0
    print("OK：未发现同模型多局时间重叠。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
