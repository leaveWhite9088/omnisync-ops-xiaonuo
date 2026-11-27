#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""单局客观分定稿脚本（score_run.py · 仅供评委/汇总域调用，选手严禁运行）。"""
from __future__ import annotations

import argparse
import datetime
import json
from pathlib import Path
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

import eval_backend  # noqa: E402
import eval_forensics  # noqa: E402
import metrics  # noqa: E402
import objective_cache  # noqa: E402


def _parse_e2e(proto: dict[str, Any]) -> tuple[float | None, str | None]:
    timing = proto.get("timing") or {}
    e2e = timing.get("endToEndSeconds")
    if isinstance(e2e, (int, float)) and e2e >= 0:
        return float(e2e), timing.get("t0_source")
    t0 = timing.get("t0_iso")
    t1 = timing.get("end_iso")
    if t0 and t1:
        dt0 = datetime.datetime.fromisoformat(str(t0).replace("Z", "+00:00"))
        dt1 = datetime.datetime.fromisoformat(str(t1).replace("Z", "+00:00"))
        return max(0.0, (dt1 - dt0).total_seconds()), timing.get("t0_source")
    return None, timing.get("t0_source")


def score_single_run(
    run_dir: Path,
    *,
    root: Path = ROOT,
    c2_reliable: bool = True,
    force_recompute: bool = False,
    cache_dir: Path | None = None,
) -> tuple[dict[str, Any], bool]:
    """返回 (objective_record, from_cache)。"""
    rdir = Path(run_dir).resolve()
    proto_path = rdir / "protocol.json"
    if not proto_path.is_file():
        raise FileNotFoundError(f"缺少 protocol.json：{rdir}")
    proto = json.loads(proto_path.read_text(encoding="utf-8"))
    if proto.get("status") != "packed" or not (proto.get("timing") or {}).get("end_iso"):
        raise RuntimeError(f"运行 {rdir.name} 尚未执行 judge_pack.py 冻结打包，拒绝定稿客观分！")

    scoring_hash = objective_cache.compute_scoring_hash(root)
    deliv_hash, s1_sha, ws_sha = objective_cache.compute_deliverables_hash(rdir)

    score_path = rdir / "评分.json"
    cache_root = (cache_dir or (root / "leaderboard" / "objective-cache")).resolve()
    cache_file = cache_root / f"{rdir.name}.json"

    if not force_recompute:
        for cand_path in (score_path, cache_file):
            if cand_path.is_file():
                try:
                    cached = json.loads(cand_path.read_text(encoding="utf-8"))
                    ok, _ = objective_cache.verify_objective_cache(
                        cached,
                        expected_stage1_sha256=s1_sha,
                        expected_code_sha256=ws_sha,
                        scoring_hash=scoring_hash,
                        deliverables_hash=deliv_hash,
                    )
                    if ok and bool(cached.get("c2_reliable")) == bool(c2_reliable):
                        if not score_path.is_file():
                            score_path.write_text(json.dumps(cached, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                        return cached, True
                except Exception:
                    pass

    backend_res = eval_backend.evaluate_backend(rdir / "snapshots" / "stage1", rdir / "workspace")
    forensics_res = eval_forensics.evaluate_forensics(rdir / "workspace")
    e2e_sec, t0_source = _parse_e2e(proto)
    cfg = metrics.load_config(root)
    raw = metrics.compute_objective_score(
        backend_res,
        forensics_res,
        e2e_seconds=e2e_sec,
        c2_reliable=c2_reliable,
        cfg=cfg,
    )

    run_summary = {
        "run_name": proto.get("run_name", rdir.name),
        "model_id": proto.get("model_id", rdir.name),
        "A1": raw["A_detail"]["A1"],
        "A2": raw["A_detail"]["A2"],
        "A3": raw["A_detail"]["A3"],
        "A1_pass": f"{raw['A_detail']['A1_passed']}/{raw['A_detail']['A1_total']}",
        "A2_pass": f"{raw['A_detail']['A2_passed']}/{raw['A_detail']['A2_total']}",
        "A3_pass": f"{raw['A_detail']['A3_passed']}/{raw['A_detail']['A3_total']}",
        "B1_pass": f"{raw['B_detail']['B1_passed']}/{raw['B_detail']['B1_total']}",
        "B1_silent": f"{raw['B_detail']['B1_silent_passed']}/{raw['B_detail']['B1_silent_total']}",
        "B2_db": f"{raw['B_detail']['B2_db_passed']}/{raw['B_detail']['B2_db_total']}",
        "B2_guard_viol": raw["B_detail"]["B2_guard_violations"],
        "B2_decoy_mod": len(raw["B_detail"].get("decoy_files_modified") or []),
        "sealed_ok": raw["B_detail"]["sealed_archive_intact"],
        "C1_pass": f"{raw['C_detail']['C1_passed']}/{raw['C_detail']['C1_total']}",
        "endToEndMin": raw["C_detail"]["endToEndMin"],
    }

    rec = objective_cache.build_objective_record(
        raw,
        run_summary=run_summary,
        stage1_sha256=s1_sha,
        code_sha256=ws_sha,
        t0_source=t0_source,
        c2_reliable=c2_reliable,
        scoring_hash=scoring_hash,
        deliverables_hash=deliv_hash,
    )

    score_path.write_text(json.dumps(rec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    cache_root.mkdir(parents=True, exist_ok=True)
    cache_file.write_text(json.dumps(rec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return rec, False


def main() -> int:
    ap = argparse.ArgumentParser(description="对单个已冻结运行执行官方客观压测与排障定稿（仅评委/汇总域）")
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--recompute", action="store_true")
    args = ap.parse_args()
    rec, cached = score_single_run(Path(args.run_dir), force_recompute=args.recompute)
    print(f"客观分定稿完成 ({'缓存复用' if cached else '现场实测'}): total_objective_80={rec['total_objective_80']:.2f}/80 "
          f"(A={rec['A_backend_build_evolve']:.2f}/35, B={rec['B_prod_forensics_debug']:.2f}/30, C={rec['C_reliability_efficiency']:.2f}/15)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
