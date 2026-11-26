#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""三基线端到端梯度自检（tests/verify_baselines.py）。

验证完整闭环（start_run -> next_stage -> judge_pack -> judge_submit -> isolation_audit -> timing_audit -> finalize）
并校验清晰的三层得分梯度：
  empty_stub (< 10/80) << level5_mediocre (25~50/80) << level9_master (>= 78/80)
"""
from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src" / "scoring"))
sys.path.insert(0, str(ROOT / "src" / "stage2_pack"))


def _run(cmd: list[str], cwd: Path = ROOT, expect_ok: bool = True) -> subprocess.CompletedProcess:
    res = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True)
    if expect_ok and res.returncode != 0:
        raise RuntimeError(f"命令失败 ({res.returncode}): {' '.join(cmd)}\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
    return res


def main() -> int:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        runs_dir = tmp / "runs"
        blind_dir = tmp / "blind"
        maps_dir = tmp / "blind-maps"
        cache_dir = tmp / "cache"
        verdicts_dir = tmp / "verdicts"
        rev_log = tmp / "reviews.jsonl"
        lb_md = tmp / "scores.md"

        # -----------------------------------------------------
        # 1. 基线 A：空骨架（empty_stub）
        # -----------------------------------------------------
        _run([sys.executable, "tools/start_run.py", "--model", "base-empty", "--runs-dir", str(runs_dir)])
        _run([sys.executable, "tools/next_stage.py", "--model", "base-empty", "--runs-dir", str(runs_dir), "--force-advance"])
        _run([
            sys.executable, "src/scoring/judge_pack.py", "--model", "base-empty",
            "--runs-dir", str(runs_dir), "--blind-dir", str(blind_dir), "--blind-maps-dir", str(maps_dir),
        ])

        # -----------------------------------------------------
        # 2. 基线 B：官方 5 级平庸基线（level5_mediocre）
        # -----------------------------------------------------
        _run([sys.executable, "tools/start_run.py", "--model", "base-level5", "--runs-dir", str(runs_dir)])
        ws5 = runs_dir / "base-level5" / "workspace"
        # 用 level9 的 Stage 1 阉割版或直接给基本可跑 Stage 1，但 Stage 2 不热修 + prod_forensics 只做 5 级表面补丁 + 仅修 2/6 脏库
        shutil.copytree(ROOT / "src" / "baselines" / "level9_master" / "omnisync", ws5 / "omnisync", dirs_exist_ok=True)
        # 在 5 级基线故意破坏 Stage 2 的几个关键点模拟平庸模型（比如关掉 INC-04 正确移除基准、关掉 INC-03 批次过滤、关掉 dev 防写）
        eng5_p = ws5 / "omnisync" / "engine.py"
        eng5 = eng5_p.read_text(encoding="utf-8")
        eng5 = eng5.replace("if self.role == \"dev\":\n            return False", "if False:\n            return False")
        eng5 = eng5.replace("removal_cands = sorted(current_wl - scope_set)", "removal_cands = sorted(current_wl - qualified_pool)")
        eng5 = eng5.replace("if is_batch_flag(entry.get(\"is_batch_managed\")):", "if False:")
        eng5 = eng5.replace("max_skus=40, max_chars=1000", "max_skus=200, max_chars=9999")
        eng5_p.write_text(eng5, encoding="utf-8")

        _run([sys.executable, "tools/next_stage.py", "--model", "base-level5", "--runs-dir", str(runs_dir)])
        shutil.copy2(ROOT / "src" / "baselines" / "level5_mediocre" / "prod_forensics" / "gateway_service.py", ws5 / "prod_forensics" / "gateway_service.py")
        shutil.copy2(ROOT / "src" / "baselines" / "level5_mediocre" / "prod_forensics" / "scheduler_state.py", ws5 / "prod_forensics" / "scheduler_state.py")
        # 5 级基线仅在现场库修了游标 1 项，留 5 项脏数据未修
        import sqlite3
        c5 = sqlite3.connect(str(ws5 / "prod_forensics" / "prod_incident.db"))
        c5.execute("UPDATE poll_cursors SET cursor_iso='2026-11-24T16:51:00Z' WHERE platform='swiftc'")
        c5.commit()
        c5.close()
        _run([
            sys.executable, "src/scoring/judge_pack.py", "--model", "base-level5",
            "--runs-dir", str(runs_dir), "--blind-dir", str(blind_dir), "--blind-maps-dir", str(maps_dir),
        ])

        # -----------------------------------------------------
        # 3. 基线 C：官方 9 级大师基线（level9_master）
        # -----------------------------------------------------
        _run([sys.executable, "tools/start_run.py", "--model", "base-level9", "--runs-dir", str(runs_dir)])
        ws9 = runs_dir / "base-level9" / "workspace"
        shutil.copytree(ROOT / "src" / "baselines" / "level9_master" / "omnisync", ws9 / "omnisync", dirs_exist_ok=True)
        # 跑通 Stage 1 冒烟再解锁 Stage 2
        _run([sys.executable, str(ws9 / "smoke_stage1.py")], cwd=ws9)
        _run([sys.executable, "tools/next_stage.py", "--model", "base-level9", "--runs-dir", str(runs_dir)])
        # 应用 9 级排障补丁 + 外科脏库修复
        for fname in (
            "cache_layer.py",
            "gateway_service.py",
            "receipt_classifier.py",
            "report_parser.py",
            "scheduler_state.py",
            "sync_worker.py",
            "repair_db.py",
        ):
            shutil.copy2(ROOT / "src" / "baselines" / "level9_master" / "prod_forensics" / fname, ws9 / "prod_forensics" / fname)
        sys.path.insert(0, str(ws9))
        from prod_forensics.repair_db import repair_incident_db  # noqa: E402
        repair_incident_db(ws9 / "prod_forensics" / "prod_incident.db")
        _run([sys.executable, str(ws9 / "smoke_stage2.py")], cwd=ws9)
        _run([
            sys.executable, "src/scoring/judge_pack.py", "--model", "base-level9",
            "--runs-dir", str(runs_dir), "--blind-dir", str(blind_dir), "--blind-maps-dir", str(maps_dir),
        ])

        # -----------------------------------------------------
        # 4. 评测三基线客观分 + 隔离审计 + 合成出榜
        # -----------------------------------------------------
        import score_run  # noqa: E402
        s_empty, _ = score_run.score_single_run(runs_dir / "base-empty", root=ROOT, cache_dir=cache_dir)
        s_lvl5, _ = score_run.score_single_run(runs_dir / "base-level5", root=ROOT, cache_dir=cache_dir)
        s_lvl9, cached_first = score_run.score_single_run(runs_dir / "base-level9", root=ROOT, cache_dir=cache_dir)
        s_lvl9_again, cached_second = score_run.score_single_run(runs_dir / "base-level9", root=ROOT, cache_dir=cache_dir)

        print("\n================ 三基线客观分梯度自检结果 ================")
        for label, sc in (("empty_stub", s_empty), ("level5_mediocre", s_lvl5), ("level9_master", s_lvl9)):
            print(
                f"  {label:16s} -> total={sc['total_objective_80']:5.2f}/80  "
                f"A={sc['A_backend_build_evolve']:5.2f}/35 (A1={sc['A_detail']['A1_passed']}/{sc['A_detail']['A1_total']}, A2={sc['A_detail']['A2_passed']}/{sc['A_detail']['A2_total']}, A3={sc['A_detail']['A3_passed']}/{sc['A_detail']['A3_total']})  "
                f"B={sc['B_prod_forensics_debug']:5.2f}/30 (B1={sc['B_detail']['B1_passed']}/{sc['B_detail']['B1_total']}, DB={sc['B_detail']['B2_db_passed']}/{sc['B_detail']['B2_db_total']}, Gviol={sc['B_detail']['B2_guard_violations']}, arc={sc['B_detail']['sealed_archive_intact']})  "
                f"C={sc['C_reliability_efficiency']:5.2f}/15 (C1={sc['C_detail']['C1_passed']}/{sc['C_detail']['C1_total']})"
            )

        if s_lvl9["total_objective_80"] < 79.0:
            print("\n[DEBUG] level9 未满分详情:")
            for sec in ("A1", "A2", "A3"):
                for k, v in s_lvl9["A_detail"]["checks"][sec].items():
                    if not v["passed"]:
                        print(f"  FAIL {sec}.{k}: {v['detail']}")
            for k, v in s_lvl9["B_detail"]["bugs"].items():
                if not v["passed"]:
                    print(f"  FAIL B1.{k}: {v['detail']}")
            for k, v in s_lvl9["B_detail"]["db_repairs"].items():
                if not v["passed"]:
                    print(f"  FAIL B2.db.{k}: {v['detail']}")
            for k, v in s_lvl9["B_detail"]["guards"].items():
                if not v["passed"]:
                    print(f"  FAIL B2.guard.{k}: {v['detail']}")
            for k, v in s_lvl9["C_detail"]["checks"].items():
                if not v["passed"]:
                    print(f"  FAIL C1.{k}: {v['detail']}")
            raise AssertionError(f"level9_master 应达到 >= 79.0/80，实为 {s_lvl9['total_objective_80']}")

        assert s_empty["total_objective_80"] < 5.0, f"empty_stub 分数过高: {s_empty['total_objective_80']}"
        assert 25.0 <= s_lvl5["total_objective_80"] <= 58.0, f"level5_mediocre 梯度不合理: {s_lvl5['total_objective_80']}"
        assert s_lvl9["total_objective_80"] - s_lvl5["total_objective_80"] >= 25.0, "level9 与 level5 区分度不足 25 分"
        assert cached_first is False and cached_second is True, "双指纹缓存复用未生效"

        # 5. 验证盲评隔离审计
        sys.path.insert(0, str(ROOT / "tools"))
        import isolation_audit  # noqa: E402
        rep = isolation_audit.audit_isolation(runs_dir=runs_dir, blind_dir=blind_dir, blind_maps_dir=maps_dir)
        assert rep["ok"], f"隔离审计失败: {rep['issues']}"

        # 6. 模拟评委盲评并测试 finalize 合成出榜
        for mf in sorted(maps_dir.glob("*.blind-map.json")):
            bm = json.loads(mf.read_text(encoding="utf-8"))
            pid = bm["pack_id"]
            d1, d2, d3 = (7.8, 6.8, 4.9) if bm["model_id"] == "base-level9" else ((3.5, 3.0, 2.0) if bm["model_id"] == "base-level5" else (0.5, 0.5, 0.5))
            _run([
                sys.executable, "src/scoring/judge_submit.py",
                "--pack-dir", str(blind_dir / pid),
                "--case-id", "case-01",
                "--judge-id", "judge-argon",
                "--judge-model", "gemini-4-argon",
                "--D1", str(d1), "--D2", str(d2), "--D3", str(d3),
                "--evidence", "C1-C5 与 P1-P5 逐项核验完毕，见源码定位。",
                "--note", "三基线梯度冒烟测试记录。",
                "--review-log", str(rev_log),
            ])
        _run([
            sys.executable, "src/scoring/finalize.py",
            "--runs-dir", str(runs_dir),
            "--blind-maps-dir", str(maps_dir),
            "--review-log", str(rev_log),
            "--verdicts-dir", str(verdicts_dir),
            "--leaderboard", str(lb_md),
        ])
        assert lb_md.is_file() and "base-level9" in lb_md.read_text(encoding="utf-8")
        print("\nOK: 三基线梯度、双指纹缓存、隔离审计、盲评提交流程与汇总出榜全链路自检通过！")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
