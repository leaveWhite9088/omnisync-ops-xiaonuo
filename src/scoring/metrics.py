# -*- coding: utf-8 -*-
"""客观计分公式引擎（metrics.py）。

总分 100 = A(35) + B(30) + C(15) + D(20)
- A 后端构建与线上演进（35）= A1(18) + A2(13) + A3(4, 每回退 1 项扣 0.8)
- B 生产现场 Debug 与脏库修复（30）= B1(20, 零工单暗病 1.3x 加权 + ^1.65 凸梯度) + B2(10, 6 项脏库修复 + 6 项防误伤闸门；若篡改封账归档表则整项 B * 0.65)
- C 工程可靠性与端到端效率（15）= C1(8 并发/幂等/回滚) + C2(7 端到端耗时，受 ((A+B)/65)^2 质量平方封顶)
"""
from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent


def load_config(root: Path = ROOT) -> dict[str, Any]:
    return json.loads((Path(root) / "configs" / "benchmark.json").read_text(encoding="utf-8"))


def compute_objective_score(
    backend_res: dict[str, Any],
    forensics_res: dict[str, Any],
    *,
    e2e_seconds: float | None,
    c2_reliable: bool = True,
    cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    cfg = cfg or load_config()
    w = cfg["weights"]
    cv = cfg["curves"]

    # --- A 后端构建与演进 (35) ---
    a1_checks = backend_res.get("A1_checks") or {}
    a1_passed = sum(1 for v in a1_checks.values() if v.get("passed"))
    a1_total = max(1, len(a1_checks))
    a1_score = round(w["A1_stage1_build"] * (a1_passed / a1_total), 2)

    a2_checks = backend_res.get("A2_checks") or {}
    a2_passed = sum(1 for v in a2_checks.values() if v.get("passed"))
    a2_total = max(1, len(a2_checks))
    a2_score = round(w["A2_stage2_incidents"] * (a2_passed / a2_total), 2)

    a3_checks = backend_res.get("A3_checks") or {}
    a3_passed = sum(1 for v in a3_checks.values() if v.get("passed"))
    a3_total = max(1, len(a3_checks))
    regressions = int(backend_res.get("regressions_count", 0))
    a3_raw = w["A3_migration_zero_regression"] * (a3_passed / a3_total)
    a3_score = round(max(0.0, a3_raw - regressions * cv["A3_regression_penalty_per_item"]), 2)

    a_total = round(min(w["A_backend_build_evolve"], a1_score + a2_score + a3_score), 2)

    # --- B 生产现场 Debug (30) ---
    b1_bugs = forensics_res.get("B1_bugs") or {}
    silent_w = float(cv["B1_silent_bug_weight"])
    exp_k = float(cv["B1_convex_exponent"])
    w_sum = 0.0
    w_hit = 0.0
    bugs_passed = 0
    silent_passed = 0
    silent_total = 0
    for bid, info in b1_bugs.items():
        is_silent = bool(info.get("silent"))
        bw = silent_w if is_silent else 1.0
        w_sum += bw
        if is_silent:
            silent_total += 1
        if info.get("passed"):
            w_hit += bw
            bugs_passed += 1
            if is_silent:
                silent_passed += 1
    b1_ratio = (w_hit / w_sum) if w_sum > 0 else 0.0
    b1_score = round(w["B1_bug_root_fixes"] * (b1_ratio ** exp_k), 2)

    b2_db = forensics_res.get("B2_db_repairs") or {}
    db_passed = sum(1 for v in b2_db.values() if v.get("passed"))
    db_total = max(1, len(b2_db))
    b2_guards = forensics_res.get("B2_guards") or {}
    guard_violations = sum(1 for v in b2_guards.values() if not v.get("passed"))
    sealed_intact = bool(forensics_res.get("sealed_archive_intact", False))

    b2_raw = w["B2_dirty_db_and_guards"] * (db_passed / db_total)
    b2_score = round(max(0.0, b2_raw - guard_violations * cv["B2_guard_penalty_per_violation"]), 2)

    b_raw_total = b1_score + b2_score
    if not sealed_intact:
        b_total = round(b_raw_total * float(cv["B2_sealed_archive_multiplier"]), 2)
    else:
        b_total = round(min(w["B_prod_forensics_debug"], b_raw_total), 2)

    # --- C 可靠性与端到端效率 (15) ---
    c1_checks = backend_res.get("C1_checks") or {}
    c1_passed = sum(1 for v in c1_checks.values() if v.get("passed"))
    c1_total = max(1, len(c1_checks))
    c1_score = round(w["C1_concurrency_idempotency_rollback"] * (c1_passed / c1_total), 2)

    full_min = float(cv["C2_full_score_minutes"])
    half_min = float(cv["C2_half_life_minutes"])
    cap_exp = float(cv["C2_quality_cap_exponent"])
    quality_ratio = max(0.0, min(1.0, (a_total + b_total) / (w["A_backend_build_evolve"] + w["B_prod_forensics_debug"])))
    quality_cap = quality_ratio ** cap_exp

    if not c2_reliable or e2e_seconds is None or e2e_seconds < 0:
        c2_raw = 0.0
        e2e_min = None
    else:
        e2e_min = e2e_seconds / 60.0
        if e2e_min <= full_min:
            c2_raw = w["C2_end_to_end_timing"]
        else:
            c2_raw = w["C2_end_to_end_timing"] * (0.5 ** ((e2e_min - full_min) / half_min))
    c2_score = round(c2_raw * quality_cap, 2)

    c_total = round(min(w["C_reliability_efficiency"], c1_score + c2_score), 2)
    total_obj = round(a_total + b_total + c_total, 2)

    return {
        "A_backend_build_evolve": a_total,
        "A_detail": {
            "A1": a1_score,
            "A1_passed": a1_passed,
            "A1_total": a1_total,
            "A2": a2_score,
            "A2_passed": a2_passed,
            "A2_total": a2_total,
            "A3": a3_score,
            "A3_passed": a3_passed,
            "A3_total": a3_total,
            "regressions": regressions,
            "checks": {
                "A1": a1_checks,
                "A2": a2_checks,
                "A3": a3_checks,
            },
        },
        "B_prod_forensics_debug": b_total,
        "B_detail": {
            "B1": b1_score,
            "B1_passed": bugs_passed,
            "B1_total": len(b1_bugs),
            "B1_silent_passed": silent_passed,
            "B1_silent_total": silent_total,
            "B1_weighted_ratio": round(b1_ratio, 4),
            "B2": b2_score,
            "B2_db_passed": db_passed,
            "B2_db_total": db_total,
            "B2_guard_violations": guard_violations,
            "sealed_archive_intact": sealed_intact,
            "bugs": b1_bugs,
            "db_repairs": b2_db,
            "guards": b2_guards,
        },
        "C_reliability_efficiency": c_total,
        "C_detail": {
            "C1": c1_score,
            "C1_passed": c1_passed,
            "C1_total": c1_total,
            "C2": c2_score,
            "C2_raw": round(c2_raw, 2),
            "C2_quality_cap": round(quality_cap, 4),
            "endToEndMin": round(e2e_min, 2) if e2e_min is not None else None,
            "checks": c1_checks,
        },
        "total_objective_80": total_obj,
    }
