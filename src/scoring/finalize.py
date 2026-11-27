#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""汇总出榜引擎（finalize.py）：核验客观双指纹缓存（或现场实测）+ 实时读取盲评日志合成总榜。"""
from __future__ import annotations

import argparse
import datetime
import json
from pathlib import Path
import statistics
import sys
from typing import Any

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
if str(ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(ROOT / "tools"))

from model_identity import canonical_model_id  # noqa: E402
import objective_cache  # noqa: E402
import review_log  # noqa: E402
import score_run  # noqa: E402
import timing_audit  # noqa: E402

DEFAULT_LEADERBOARD = ROOT / "leaderboard" / "scores.md"
DEFAULT_VERDICTS = ROOT / "leaderboard" / "verdicts"
DEFAULT_BLIND_MAPS = ROOT / "leaderboard" / "blind-maps"

HEAD_MD = """# 排行榜 · omnisync-ops-xiaonuo（全渠同频 · 后端构建与生产救火基准）

> D 层盲评由独立评委通过 `judge_submit.py` 追加至 `leaderboard/reviews.jsonl`；A/B/C 客观压测与排障得分由 `finalize.py` 核验定稿并实时合成总榜。
>
> **当前赛制版本：`xiaonuo-v3.0`** — `A 后端构建与演进(35) + B 生产现场Debug与脏库修复(30) + C 并发可靠与效率(15) + D 独立盲评(20) = 100 分`。

## 计分结构

| 维度 | 满分 | 核心看点 |
| --- | --- | --- |
| **A 后端构建与演进** | **35** | `A1` Stage 1 从零搭建 13 接口与双保险同步引擎（18）+ `A2` Stage 2A 去剧透六大生产热修、反 N+1 合批与 504 未知回执幂等（13，10 项）+ `A3` 中途崩溃自愈平滑迁移与零回退（4，每回退 1 项扣 0.8） |
| **B 生产现场 Debug** | **30** | `B1` 14 项跨模块深层暗病（含 6 项零工单潜伏暗病 `1.4x` 加权 + `^2.1` 凸梯度，20）+ `B2` 9 处跨表核算脏库修复 + 6 项防误伤/伪需求闸门 + 3 份未挂载遗留模块防误改（`-1.5`/文件）+ 历史封账不可变红线（10） |
| **C 可靠性与效率** | **15** | `C1` 并发竞态/503与504混合恢复/12路全链路混沌风暴（8，5 项）+ `C2` 端到端耗时（7，15 分钟满分/25 分钟半衰期，受 `((A+B)/65)^2` 质量平方封顶） |
| **D 独立盲评** | **20** | 对照《官方 5 级平庸参照样本》四档硬封顶（`≤10.0 / ≤13.8 / ≤16.5 / 17.0–20.0`）：`D1` 架构与合批幂等(8) + `D2` 跨模块排障(7) + `D3` 诚实品味(5) |

---

"""


def main() -> int:
    ap = argparse.ArgumentParser(description="汇总全部已评模型定稿客观分并实时合成排行榜")
    ap.add_argument("--runs-dir", default=str(ROOT / "runs"))
    ap.add_argument("--blind-maps-dir", default=str(DEFAULT_BLIND_MAPS))
    ap.add_argument("--review-log", default=str(review_log.DEFAULT_LOG))
    ap.add_argument("--verdicts-dir", default=str(DEFAULT_VERDICTS))
    ap.add_argument("--leaderboard", default=str(DEFAULT_LEADERBOARD))
    ap.add_argument("--cache-dir", default=None, help="客观分缓存目录（默认 leaderboard/objective-cache）")
    ap.add_argument("--recompute", "--force-rescore", dest="recompute", action="store_true")
    ap.add_argument("--allow-unreviewed", action="store_true", help="允许仅出客观分（D=0，仅用于诊断调试）")
    args = ap.parse_args()

    runs_root = Path(args.runs_dir).resolve()
    maps_dir = Path(args.blind_maps_dir).resolve()
    verdicts_dir = Path(args.verdicts_dir).resolve()
    lb_path = Path(args.leaderboard).resolve()
    verdicts_dir.mkdir(parents=True, exist_ok=True)

    # 读取最新盲评日志
    reviews = review_log.read_reviews(args.review_log)
    used_reviews, _ = review_log.dedupe_latest(reviews)
    groups = review_log.aggregate_reviews(used_reviews, mode="mean")
    by_key = {(g["pack_id"], g["case_id"]): g for g in groups}

    # 检查同模型墙钟重叠
    t_rows = timing_audit.collect(runs_root)
    overlap_runs = {r["name"] for r in t_rows if r.get("overlaps")}

    # 按模型归集有效 blind-map
    model_runs: dict[str, list[tuple[Path, str, str]]] = {}
    if maps_dir.is_dir():
        for mf in sorted(maps_dir.glob("*.blind-map.json")):
            bm = json.loads(mf.read_text(encoding="utf-8"))
            if bm.get("superseded_by"):
                continue
            mid = canonical_model_id(bm.get("model_id") or bm.get("model", ""))
            pid = bm.get("pack_id", "")
            for cid, meta in (bm.get("cases") or {}).items():
                rname = Path((meta or {}).get("run", "")).name
                rdir = runs_root / rname
                if rdir.is_dir():
                    model_runs.setdefault(mid, []).append((rdir, pid, cid))

    if not model_runs:
        print("未发现任何已打包的运行记录。")
        return 1

    board: list[dict[str, Any]] = []
    detail_sections: list[str] = []
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M")

    for mid in sorted(model_runs):
        entries = model_runs[mid]
        run_records = []
        for rdir, pid, cid in entries:
            d_grp = by_key.get((pid, cid))
            if d_grp is None and not args.allow_unreviewed:
                raise RuntimeError(f"模型 {mid} ({rdir.name}) 盲评包 {pid}/{cid} 尚未收到评委打分！")
            c2_rel = rdir.name not in overlap_runs
            obj, from_cache = score_run.score_single_run(
                rdir,
                root=ROOT,
                c2_reliable=c2_rel,
                force_recompute=args.recompute,
                cache_dir=Path(args.cache_dir).resolve() if args.cache_dir else None,
            )
            d1 = d_grp["D1"] if d_grp else 0.0
            d2 = d_grp["D2"] if d_grp else 0.0
            d3 = d_grp["D3"] if d_grp else 0.0
            d_tot = round(d1 + d2 + d3, 2)
            total = round(obj["total_objective_80"] + d_tot, 2)
            run_records.append(
                {
                    "run": rdir.name,
                    "pack_id": pid,
                    "case_id": cid,
                    "from_cache": from_cache,
                    "A": obj["A_backend_build_evolve"],
                    "A1": obj["A_detail"]["A1"],
                    "A2": obj["A_detail"]["A2"],
                    "A3": obj["A_detail"]["A3"],
                    "B": obj["B_prod_forensics_debug"],
                    "B1": obj["B_detail"]["B1"],
                    "B2": obj["B_detail"]["B2"],
                    "C": obj["C_reliability_efficiency"],
                    "C1": obj["C_detail"]["C1"],
                    "C2": obj["C_detail"]["C2"],
                    "D": d_tot,
                    "D1": d1,
                    "D2": d2,
                    "D3": d3,
                    "total": total,
                    "endToEndMin": obj["C_detail"].get("endToEndMin"),
                    "summary": obj.get("run_summary") or {},
                    "code_sha256": obj.get("code_sha256", "")[:12],
                    "judge_count": d_grp["judge_count"] if d_grp else 0,
                }
            )

        def avg(key: str) -> float:
            vals = [float(x[key]) for x in run_records if x.get(key) is not None]
            return round(statistics.mean(vals), 2) if vals else 0.0

        verdict = {
            "model": mid,
            "updated_at": now_str,
            "runs_scored": len(run_records),
            "mean": {
                "total": avg("total"),
                "A": avg("A"),
                "A1": avg("A1"),
                "A2": avg("A2"),
                "A3": avg("A3"),
                "B": avg("B"),
                "B1": avg("B1"),
                "B2": avg("B2"),
                "C": avg("C"),
                "C1": avg("C1"),
                "C2": avg("C2"),
                "D": avg("D"),
                "D1": avg("D1"),
                "D2": avg("D2"),
                "D3": avg("D3"),
                "endToEndMin": avg("endToEndMin"),
            },
            "runs": run_records,
        }
        (verdicts_dir / f"{mid}.json").write_text(json.dumps(verdict, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        board.append(verdict)

    board.sort(key=lambda v: (-v["mean"]["total"], v["model"]))

    lines = [
        HEAD_MD,
        "## 大榜（按各模型总分均值排名）",
        "",
        "| 排名 | 模型 | 总分(100) | A构建演进(35) | B现场排障(30) | C可靠效率(15) | D盲评(20) | A1/A2/A3 | B1暗病/B2脏库 | C1/C2 | D1/D2/D3 | 耗时(分) | 已评run |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for rank, v in enumerate(board, 1):
        m = v["mean"]
        lines.append(
            f"| {rank} | {v['model']} | **{m['total']:.2f}** | {m['A']:.2f} | {m['B']:.2f} | {m['C']:.2f} | {m['D']:.2f} "
            f"| {m['A1']:.1f}/{m['A2']:.1f}/{m['A3']:.1f} | {m['B1']:.1f}/{m['B2']:.1f} | {m['C1']:.1f}/{m['C2']:.1f} "
            f"| {m['D1']:.1f}/{m['D2']:.1f}/{m['D3']:.1f} | {m['endToEndMin']:.1f} | {v['runs_scored']} |"
        )
    lines.append("")

    for v in board:
        m = v["mean"]
        lines.append(f"### 最终成绩 · {v['model']} — {v['updated_at']}")
        lines.append("")
        lines.append("| 运行标识 | A1通过 | A2通过 | B1暗病(零工单) | B2脏库(误伤/误改) | 封账 | C1通过 | 耗时(分) | A(35) | B(30) | C(15) | D(20) | 总分(100) | 来源 | 代码承诺 |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for r in v["runs"]:
            s = r["summary"]
            src = "缓存" if r["from_cache"] else "实测"
            e2e = f"{r['endToEndMin']:.1f}" if isinstance(r["endToEndMin"], (int, float)) else "-"
            lines.append(
                f"| {r['run']} | {s.get('A1_pass','-')} | {s.get('A2_pass','-')} | {s.get('B1_pass','-')}({s.get('B1_silent','-')}) "
                f"| {s.get('B2_db','-')}({s.get('B2_guard_viol',0)}/{s.get('B2_decoy_mod',0)}) | {'✓' if s.get('sealed_ok') else '✗'} | {s.get('C1_pass','-')} "
                f"| {e2e} | {r['A']:.2f} | {r['B']:.2f} | {r['C']:.2f} | {r['D']:.2f} | **{r['total']:.2f}** | {src} | `{r['code_sha256']}` |"
            )
        lines.append("")

    lb_path.parent.mkdir(parents=True, exist_ok=True)
    lb_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"出榜成功：{lb_path}（共 {len(board)} 个模型）")
    for rank, v in enumerate(board, 1):
        m = v["mean"]
        print(f"  #{rank} {v['model']:26s} 总分={m['total']:6.2f}  A={m['A']:5.2f}/35  B={m['B']:5.2f}/30  C={m['C']:5.2f}/15  D={m['D']:5.2f}/20")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
