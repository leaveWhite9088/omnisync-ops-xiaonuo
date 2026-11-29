#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""评委提交单条 D 层盲评打分与无泄密查缺工具（judge_submit.py · D = D1 8 + D2 7 + D3 5 = 20）。

退出码约定：
  0 — 提交成功或查缺成功
  1 — 参数错误、校验失败或覆盖纠错缺少原因
  2 — 重复提交被默认防重机制拒绝（同一 pack_id + case_id + judge_id 已存在记录）
"""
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

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_DUPLICATE = 2


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="提交匿名盲评包 D1/D2/D3 得分（默认一案一评防重，支持只读无泄密查缺）")
    ap.add_argument("--pack-dir", required=True, help="匿名盲评包目录路径")
    ap.add_argument("--judge-id", required=True, help="评委唯一标识")
    ap.add_argument("--check-missing", action="store_true", help="只读查缺模式：仅输出该评委已提交与未提交的案例编号清单，绝不泄露分数、评语或他评信息")
    ap.add_argument("--json", dest="as_json", action="store_true", help="与 --check-missing 联用，以 JSON 输出查缺清单")
    ap.add_argument("--case-id", default=None, help="被评案例编号（如 case-01）")
    ap.add_argument("--judge-model", default=None, help="评委所用模型标识")
    ap.add_argument("--D1", type=float, default=None, help="D1 后端架构解耦与事务演进品味 (0-8)")
    ap.add_argument("--D2", type=float, default=None, help="D2 生产排障根因洞察与外科精准度 (0-7)")
    ap.add_argument("--D3", type=float, default=None, help="D3 声明诚实度与代码整洁度 (0-5)")
    ap.add_argument("--evidence", default=None, help="必填：C1-C5 与 P1-P5 声明源码核验结论及对照 5 级样本定位")
    ap.add_argument("--note", default=None, help="必填：最强反证与核心工程短板")
    ap.add_argument("--review-log", default=str(review_log.DEFAULT_LOG))
    # 仅维护/汇总侧人工纠错专用开关，不在普通评委提交指引中暴露
    ap.add_argument("--allow-override", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--override-reason", default=None, help=argparse.SUPPRESS)
    args = ap.parse_args(argv)

    pack_dir = Path(args.pack_dir).resolve()
    manifest_path = pack_dir / "pack.json"
    if not manifest_path.is_file():
        print(f"找不到盲评包清单：{manifest_path}")
        return EXIT_ERROR

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    pack_id = manifest.get("pack_id")
    case_ids = [c.get("case_id") for c in (manifest.get("cases") or []) if c.get("case_id")]
    if not pack_id or not case_ids:
        print(f"盲评包清单无效：pack={pack_id} cases={case_ids}")
        return EXIT_ERROR

    judge_id = args.judge_id.strip()
    if not judge_id:
        print("--judge-id 不能为空。")
        return EXIT_ERROR

    # 模式 A：只读无泄密查缺
    if args.check_missing:
        try:
            report = review_log.check_missing_cases(
                args.review_log,
                pack_id=pack_id,
                case_ids=case_ids,
                judge_id=judge_id,
                judge_model=args.judge_model.strip() if args.judge_model else None,
            )
        except Exception as e:
            print("查缺失败：" + str(e))
            return EXIT_ERROR
        if args.as_json:
            print(json.dumps(report, ensure_ascii=False, indent=2))
        else:
            submitted_str = ", ".join(report["submitted_cases"]) if report["submitted_cases"] else "(无)"
            missing_str = ", ".join(report["missing_cases"]) if report["missing_cases"] else "(无)"
            print(f"盲评包: {report['pack_id']}  评委: {report['judge_id']}  总案例数: {report['total_cases']}")
            print(f"  已提交: {submitted_str}")
            print(f"  未提交: {missing_str}")
        return EXIT_OK

    # 模式 B：正常提交（或维护侧显式纠错提交）
    missing_args = []
    if not args.case_id:
        missing_args.append("--case-id")
    if not args.judge_model:
        missing_args.append("--judge-model")
    if args.D1 is None:
        missing_args.append("--D1")
    if args.D2 is None:
        missing_args.append("--D2")
    if args.D3 is None:
        missing_args.append("--D3")
    if args.evidence is None:
        missing_args.append("--evidence")
    if args.note is None:
        missing_args.append("--note")
    if missing_args:
        print("提交模式缺少必填参数：" + ", ".join(missing_args))
        return EXIT_ERROR

    if args.case_id not in case_ids:
        print(f"case_id 无效：pack={pack_id} case={args.case_id} (可用: {case_ids})")
        return EXIT_ERROR

    if len(args.evidence.strip()) < 12:
        print("--evidence 过短；请逐条列出 C1-C5 / P1-P5 核验结果与源码证据。")
        return EXIT_ERROR
    if len(args.note.strip()) < 4:
        print("--note 不能为空；请写出最强反证或工程短板。")
        return EXIT_ERROR

    reason_text = (args.override_reason or "").strip()
    if args.allow_override and not reason_text:
        print("提交失败：显式开启 --allow-override 纠错通道时必须同时填写非空 --override-reason。")
        return EXIT_ERROR
    if not args.allow_override and reason_text:
        print("提交失败：传入了 --override-reason 但未显式开启 --allow-override。")
        return EXIT_ERROR

    rec = {
        "schema_version": review_log.SCHEMA_VERSION,
        "judge_id": judge_id,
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
            allow_override=bool(args.allow_override),
            override_reason=reason_text if args.allow_override else None,
            return_prior_count=True,
        )
    except review_log.DuplicateReviewError as e:
        print("重复提交已拒绝（exit=2）：" + str(e))
        return EXIT_DUPLICATE
    except review_log.OverrideReasonRequiredError as e:
        print("提交失败：" + str(e))
        return EXIT_ERROR
    except Exception as e:
        print("提交失败：" + str(e))
        return EXIT_ERROR

    if prior > 0:
        sup_id = saved.get("supersedes_review_id", "")
        print(
            f"人工纠错提交成功（替代 review_id={sup_id}，历史记录已保留）："
            f"review_id={saved['review_id']}  pack={pack_id}  case={args.case_id}  D={saved['total']:.2f}/20"
        )
    else:
        print(
            f"评分提交成功：review_id={saved['review_id']}  pack={pack_id}  case={args.case_id}  D={saved['total']:.2f}/20"
        )
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
