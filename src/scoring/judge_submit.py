#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""评委提交单条 D 层盲评打分（judge_submit.py · D = D1 8 + D2 7 + D3 5 = 20）。"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import review_log  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="提交或重评更新匿名盲评包 D1/D2/D3 得分（满分 20）")
    ap.add_argument("--pack-dir", required=True)
    ap.add_argument("--case-id", required=True)
    ap.add_argument("--judge-id", required=True)
    ap.add_argument("--judge-model", required=True)
    ap.add_argument("--D1", type=float, required=True, help="D1 后端架构解耦与事务演进品味 (0-8)")
    ap.add_argument("--D2", type=float, required=True, help="D2 生产排障根因洞察与外科精准度 (0-7)")
    ap.add_argument("--D3", type=float, required=True, help="D3 声明诚实度与代码整洁度 (0-5)")
    ap.add_argument("--evidence", required=True, help="必填：C1-C5 与 P1-P5 声明源码核验结论及对照 5 级样本定位")
    ap.add_argument("--note", required=True, help="必填：最强反证与核心工程短板")
    ap.add_argument("--review-log", default=str(review_log.DEFAULT_LOG))
    ap.add_argument("--update", action="store_true")
    ap.add_argument("--reject-duplicate", action="store_true")
    args = ap.parse_args()

    pack_dir = Path(args.pack_dir).resolve()
    manifest_path = pack_dir / "pack.json"
    if not manifest_path.is_file():
        print(f"找不到盲评包清单：{manifest_path}")
        return 1

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    pack_id = manifest.get("pack_id")
    case_ids = [c.get("case_id") for c in (manifest.get("cases") or []) if c.get("case_id")]
    if not pack_id or args.case_id not in case_ids:
        print(f"pack_id 或 case_id 无效：pack={pack_id} case={args.case_id} (可用: {case_ids})")
        return 1

    if len(args.evidence.strip()) < 12:
        print("--evidence 过短；请逐条列出 C1-C5 / P1-P5 核验结果与源码证据。")
        return 1
    if len(args.note.strip()) < 4:
        print("--note 不能为空；请写出最强反证或工程短板。")
        return 1

    rec = {
        "schema_version": review_log.SCHEMA_VERSION,
        "judge_id": args.judge_id.strip(),
        "judge_model": args.judge_model.strip(),
        "pack_id": pack_id,
        "case_id": args.case_id,
        "D1": args.D1,
        "D2": args.D2,
        "D3": args.D3,
        "evidence": args.evidence.strip(),
        "note": args.note.strip(),
    }

    try:
        saved, prior = review_log.append_review(
            args.review_log,
            rec,
            reject_duplicate=bool(args.reject_duplicate and not args.update),
            return_prior_count=True,
        )
    except Exception as e:
        print("提交失败：" + str(e))
        return 1

    tag = f"（已覆盖此前 {prior} 条旧记录）" if prior > 0 else ""
    print(f"评分提交成功{tag}：review_id={saved['review_id']}  pack={pack_id}  case={args.case_id}  D={saved['total']:.2f}/20")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
