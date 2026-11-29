#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""盲评提交默认防重、显式纠错审计链与无泄密查缺自动化测试（tests/test_review_audit.py）。"""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
SCORING_DIR = ROOT / "src" / "scoring"
if str(SCORING_DIR) not in sys.path:
    sys.path.insert(0, str(SCORING_DIR))

import review_log  # noqa: E402

JUDGE_SUBMIT = SCORING_DIR / "judge_submit.py"
JUDGE_PACK = SCORING_DIR / "judge_pack.py"


def _make_pack(base: Path, pack_id: str = "pack-20261129-000001-deadbeef", cases: tuple[str, ...] = ("case-01", "case-02")) -> Path:
    pack_dir = base / pack_id
    pack_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "pack_id": pack_id,
        "created_at": "2026-11-29T10:00:00+08:00",
        "cases": [{"case_id": c} for c in cases],
    }
    (pack_dir / "pack.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return pack_dir


def _run_submit(args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(JUDGE_SUBMIT), *args],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


class TestReviewAuditMechanism(unittest.TestCase):
    def test_01_default_rejects_duplicate_and_allows_distinct_judge(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pack_dir = _make_pack(tmp, cases=("case-01",))
            log_path = tmp / "reviews.jsonl"

            base_cmd = [
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-alpha",
                "--judge-model", "model-alpha",
                "--D1", "6.5", "--D2", "5.5", "--D3", "4.0",
                "--evidence", "C1-C5 与 P1-P5 逐条核验完毕，源码定位清晰。",
                "--note", "核心短板：边界重试锁粒度偏粗。",
                "--review-log", str(log_path),
            ]
            r1 = _run_submit(base_cmd)
            self.assertEqual(r1.returncode, 0, msg=r1.stdout + r1.stderr)
            self.assertEqual(len(review_log.read_reviews(log_path)), 1)

            # 同一评委重复提交同一案例 -> 默认拒绝，返回退出码 2，且不追加日志
            r2 = _run_submit(base_cmd)
            self.assertEqual(r2.returncode, 2, msg=r2.stdout + r2.stderr)
            self.assertIn("重复提交已拒绝", r2.stdout)
            self.assertEqual(len(review_log.read_reviews(log_path)), 1)

            # 底层 review_log.append_review 同样默认拒绝重复
            with self.assertRaises(review_log.DuplicateReviewError) as ctx:
                review_log.append_review(
                    log_path,
                    {
                        "judge_id": "judge-alpha",
                        "judge_model": "model-alpha",
                        "pack_id": "pack-20261129-000001-deadbeef",
                        "case_id": "case-01",
                        "D1": 7.0,
                        "D2": 6.0,
                        "D3": 4.5,
                    },
                )
            self.assertTrue(ctx.exception.existing_review_id)
            self.assertEqual(len(review_log.read_reviews(log_path)), 1)

            # 不同模型家族的新评委对同一案例提交 -> 允许通过并可求均值
            other_cmd = [
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-beta",
                "--judge-model", "model-beta",
                "--D1", "7.5", "--D2", "6.5", "--D3", "4.0",
                "--evidence", "独立二评：C1-C5 与 P1-P5 源码复核一致。",
                "--note", "整体扎实，仅缓存失效路径可再精简。",
                "--review-log", str(log_path),
            ]
            r3 = _run_submit(other_cmd)
            self.assertEqual(r3.returncode, 0, msg=r3.stdout + r3.stderr)
            rows = review_log.read_reviews(log_path)
            self.assertEqual(len(rows), 2)
            used, dups = review_log.dedupe_latest(rows)
            self.assertEqual(dups, 0)
            agg = review_log.aggregate_reviews(used, mode="mean")
            self.assertEqual(agg[0]["judge_count"], 2)
            self.assertAlmostEqual(agg[0]["D"], 17.0, places=2)

    def test_02_override_without_reason_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pack_dir = _make_pack(tmp, cases=("case-01",))
            log_path = tmp / "reviews.jsonl"

            first_cmd = [
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-alpha",
                "--judge-model", "model-alpha",
                "--D1", "5.0", "--D2", "4.5", "--D3", "3.0",
                "--evidence", "初评记录：C1-C5 核验存在待确认项。",
                "--note", "初评短板说明。",
                "--review-log", str(log_path),
            ]
            self.assertEqual(_run_submit(first_cmd).returncode, 0)

            # 仅开 --allow-override 但未填原因 -> 拒绝
            r_no_reason = _run_submit(first_cmd + ["--allow-override"])
            self.assertEqual(r_no_reason.returncode, 1, msg=r_no_reason.stdout + r_no_reason.stderr)
            self.assertIn("--override-reason", r_no_reason.stdout)
            self.assertEqual(len(review_log.read_reviews(log_path)), 1)

            # 仅开 --allow-override 且原因全空白 -> 拒绝
            r_blank_reason = _run_submit(first_cmd + ["--allow-override", "--override-reason", "   "])
            self.assertEqual(r_blank_reason.returncode, 1, msg=r_blank_reason.stdout + r_blank_reason.stderr)
            self.assertEqual(len(review_log.read_reviews(log_path)), 1)

            # 底层直接调用 allow_override=True 且无原因 -> 抛出 OverrideReasonRequiredError
            with self.assertRaises(review_log.OverrideReasonRequiredError):
                review_log.append_review(
                    log_path,
                    {
                        "judge_id": "judge-alpha",
                        "judge_model": "model-alpha",
                        "pack_id": "pack-20261129-000001-deadbeef",
                        "case_id": "case-01",
                        "D1": 6.0,
                        "D2": 5.0,
                        "D3": 3.5,
                    },
                    allow_override=True,
                    override_reason="  ",
                )
            self.assertEqual(len(review_log.read_reviews(log_path)), 1)

    def test_03_explicit_correction_appends_audit_chain_and_takes_effect_live(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pack_dir = _make_pack(tmp, cases=("case-01",))
            log_path = tmp / "reviews.jsonl"

            r1 = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-alpha",
                "--judge-model", "model-alpha",
                "--D1", "5.0", "--D2", "4.0", "--D3", "3.0",
                "--evidence", "初评记录：C1-C5 漏看合批实现所在文件。",
                "--note", "初评误判为存在单品循环。",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r1.returncode, 0, msg=r1.stdout + r1.stderr)
            first_raw_lines = log_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(first_raw_lines), 1)
            first_rec = json.loads(first_raw_lines[0])

            # 人工显式更正（同时开启 --allow-override 与非空 --override-reason）
            reason_1 = "硬事实漏判更正：源码 batch_writer.py 已按仓合批，撤销 N+1 封顶"
            r2 = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-alpha",
                "--judge-model", "model-alpha",
                "--D1", "7.2", "--D2", "6.3", "--D3", "4.5",
                "--evidence", "更正核验：batch_writer.py 按仓合批与 504 对账完整落地。",
                "--note", "仅局部日志措辞可优化。",
                "--review-log", str(log_path),
                "--allow-override",
                "--override-reason", reason_1,
            ])
            self.assertEqual(r2.returncode, 0, msg=r2.stdout + r2.stderr)

            # 历史行保持原封不动，追加新行且携带审计字段
            lines_after = log_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines_after), 2)
            self.assertEqual(lines_after[0], first_raw_lines[0])
            second_rec = json.loads(lines_after[1])
            self.assertEqual(second_rec["override_reason"], reason_1)
            self.assertEqual(second_rec["supersedes_review_id"], first_rec["review_id"])
            self.assertNotEqual(second_rec["review_id"], first_rec["review_id"])

            # 汇总实时按同评委最新一条生效
            rows = review_log.read_reviews(log_path)
            used, dups = review_log.dedupe_latest(rows)
            self.assertEqual(dups, 1)
            self.assertEqual(len(used), 1)
            self.assertEqual(used[0]["review_id"], second_rec["review_id"])
            agg = review_log.aggregate_reviews(used, mode="mean")
            self.assertAlmostEqual(agg[0]["D"], 18.0, places=2)

            # 二次更正时，supersedes_review_id 自动指向最近一条更正记录形成链式追溯
            reason_2 = "锚点修订：微调 D3 诚实度 0.2 分"
            r3 = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-alpha",
                "--judge-model", "model-alpha",
                "--D1", "7.2", "--D2", "6.3", "--D3", "4.7",
                "--evidence", "二次核验：DECISIONS.md 与源码 100% 一致。",
                "--note", "无明显短板。",
                "--review-log", str(log_path),
                "--allow-override",
                "--override-reason", reason_2,
            ])
            self.assertEqual(r3.returncode, 0, msg=r3.stdout + r3.stderr)
            rows3 = review_log.read_reviews(log_path)
            self.assertEqual(len(rows3), 3)
            self.assertEqual(rows3[2]["supersedes_review_id"], second_rec["review_id"])
            self.assertEqual(rows3[2]["override_reason"], reason_2)
            used3, dups3 = review_log.dedupe_latest(rows3)
            self.assertEqual(dups3, 2)
            self.assertAlmostEqual(review_log.aggregate_reviews(used3)[0]["D"], 18.2, places=2)

    def test_04_check_missing_accurate_and_zero_leak(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pack_dir = _make_pack(tmp, cases=("case-01", "case-02", "case-03"))
            log_path = tmp / "reviews.jsonl"

            # judge-a 提交 case-01
            self.assertEqual(
                _run_submit([
                    "--pack-dir", str(pack_dir),
                    "--case-id", "case-01",
                    "--judge-id", "judge-a",
                    "--judge-model", "model-a",
                    "--D1", "7.77", "--D2", "6.66", "--D3", "4.44",
                    "--evidence", "SECRET_EVIDENCE_ALPHA_XYZ 源码完整核验通过。",
                    "--note", "SECRET_NOTE_ALPHA_XYZ",
                    "--review-log", str(log_path),
                ]).returncode,
                0,
            )

            # 另一位评委 judge-secret-beta 提交全部 3 个案例
            for cid in ("case-01", "case-02", "case-03"):
                self.assertEqual(
                    _run_submit([
                        "--pack-dir", str(pack_dir),
                        "--case-id", cid,
                        "--judge-id", "judge-secret-beta",
                        "--judge-model", "secret-model-beta",
                        "--D1", "3.33", "--D2", "2.22", "--D3", "1.11",
                        "--evidence", "SECRET_EVIDENCE_BETA_999 另一评委私有证据。",
                        "--note", "SECRET_NOTE_BETA_999",
                        "--review-log", str(log_path),
                    ]).returncode,
                    0,
                )

            # 文本模式与 JSON 模式分别核验：清单准确 + 零分数/零评语/零他评泄露
            forbidden_tokens = (
                "7.77", "6.66", "4.44", "18.87",
                "3.33", "2.22", "1.11", "6.66",
                "SECRET_EVIDENCE_ALPHA_XYZ", "SECRET_NOTE_ALPHA_XYZ",
                "SECRET_EVIDENCE_BETA_999", "SECRET_NOTE_BETA_999",
                "judge-secret-beta", "secret-model-beta",
                "D1", "D2", "D3", "evidence", "note", "review_id",
            )

            r_txt = _run_submit([
                "--pack-dir", str(pack_dir),
                "--judge-id", "judge-a",
                "--check-missing",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_txt.returncode, 0, msg=r_txt.stdout + r_txt.stderr)
            self.assertIn("case-01", r_txt.stdout)
            self.assertIn("case-02", r_txt.stdout)
            self.assertIn("case-03", r_txt.stdout)
            for tok in forbidden_tokens:
                self.assertNotIn(tok, r_txt.stdout, msg=f"文本查缺输出泄露敏感信息: {tok}")

            r_json = _run_submit([
                "--pack-dir", str(pack_dir),
                "--judge-id", "judge-a",
                "--check-missing",
                "--json",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_json.returncode, 0, msg=r_json.stdout + r_json.stderr)
            payload = json.loads(r_json.stdout)
            self.assertEqual(
                set(payload.keys()),
                {"pack_id", "judge_id", "total_cases", "submitted_cases", "missing_cases"},
            )
            self.assertEqual(payload["submitted_cases"], ["case-01"])
            self.assertEqual(payload["missing_cases"], ["case-02", "case-03"])
            self.assertEqual(payload["total_cases"], 3)
            for tok in forbidden_tokens:
                self.assertNotIn(tok, r_json.stdout, msg=f"JSON 查缺输出泄露敏感信息: {tok}")

    def test_05_submit_template_hides_override_and_help_hides_maintenance_flags(self) -> None:
        pack_src = JUDGE_PACK.read_text(encoding="utf-8")
        self.assertNotIn("--allow-override", pack_src)
        self.assertNotIn("--override-reason", pack_src)
        self.assertNotIn("--update", pack_src)

        r_help = _run_submit(["--help"])
        self.assertEqual(r_help.returncode, 0)
        self.assertNotIn("--allow-override", r_help.stdout)
        self.assertNotIn("--override-reason", r_help.stdout)
        self.assertIn("--check-missing", r_help.stdout)

    def test_06_judge_identity_normalization_positive_and_negative(self) -> None:
        # 正例：同一评委的各类角色前后缀、大小写、分隔符、数字顺序与 8 位日期戳变体全部归并
        same_variants = [
            "judge-gemini-4-argon",
            "gemini-4-argon",
            "gemini4-argon",
            "geminiargon4",
            "Gemini_4_Argon",
            "gemini-4-argon-20261129",
            "blind-reviewer-gemini-4-argon",
            "评委-gemini-4-argon",
            "gemini-4-argon-评审",
        ]
        normalized = {review_log.normalize_judge_key(v) for v in same_variants}
        self.assertEqual(len(normalized), 1, msg=f"应全部归并为同一指纹，实际得到: {normalized}")

        # 反例：不同模型与不同版本号（尤其 5.3 vs 3.5）必须严格区分
        self.assertNotEqual(
            review_log.normalize_judge_key("gemini-4-argon"),
            review_log.normalize_judge_key("gemini-4-carbon"),
        )
        self.assertNotEqual(
            review_log.normalize_judge_key("glm-5.3-flash"),
            review_log.normalize_judge_key("glm-3.5-flash"),
        )
        self.assertNotEqual(
            review_log.normalize_judge_key("kimi-k3.1-pro"),
            review_log.normalize_judge_key("kimi-k1.3-pro"),
        )
        self.assertNotEqual(
            review_log.normalize_judge_key("gemini-4-argon"),
            review_log.normalize_judge_key("gemini-3-argon"),
        )

    def test_07_anti_rename_dedupe_check_missing_and_human_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pack_dir = _make_pack(tmp, cases=("case-01", "case-02"))
            log_path = tmp / "reviews.jsonl"

            # 首次提交：judge-gemini-4-argon / gemini-4-argon
            r1 = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-gemini-4-argon",
                "--judge-model", "gemini-4-argon",
                "--D1", "6.0", "--D2", "5.0", "--D3", "4.0",
                "--evidence", "初评记录：C1-C5 与 P1-P5 源码逐项核验完毕。",
                "--note", "初评短板说明。",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r1.returncode, 0, msg=r1.stdout + r1.stderr)

            # 换写法（大小写/分隔符/日期戳/无前缀）重复提交 -> 必须拒绝（exit=2）
            for alias in ("Gemini_4_Argon", "geminiargon4", "gemini-4-argon-20261129", "reviewer-gemini4-argon"):
                r_dup = _run_submit([
                    "--pack-dir", str(pack_dir),
                    "--case-id", "case-01",
                    "--judge-id", alias,
                    "--judge-model", "gemini-4-argon",
                    "--D1", "7.0", "--D2", "6.0", "--D3", "4.5",
                    "--evidence", "换名重评尝试：C1-C5 与 P1-P5 核验。",
                    "--note", "换名重评短板。",
                    "--review-log", str(log_path),
                ])
                self.assertEqual(r_dup.returncode, 2, msg=f"alias={alias} 应被拒绝: {r_dup.stdout}")

            # 彻底换评委 ID 但仍用同一非人工模型 -> 同步比对非人工模型名命中，必须拒绝（exit=2）
            r_same_model = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "fresh-alias-xyz",
                "--judge-model", "Gemini_4_Argon-20261129",
                "--D1", "7.0", "--D2", "6.0", "--D3", "4.5",
                "--evidence", "换 ID 同模型重评尝试：C1-C5 核验。",
                "--note", "同模型换 ID 短板。",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_same_model.returncode, 2, msg=r_same_model.stdout)

            # 换不同模型家族 -> 允许通过
            r_carbon = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-gemini-4-carbon",
                "--judge-model", "gemini-4-carbon",
                "--D1", "7.0", "--D2", "6.0", "--D3", "4.0",
                "--evidence", "异构模型二评：C1-C5 与 P1-P5 核验一致。",
                "--note", "二评短板说明。",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_carbon.returncode, 0, msg=r_carbon.stdout + r_carbon.stderr)

            # 人工评委（judge_model=human）：不同人允许各自提交，同一人换前缀/日期戳被拒
            r_h1 = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-alice",
                "--judge-model", "human",
                "--D1", "6.5", "--D2", "5.5", "--D3", "4.0",
                "--evidence", "人工评委 Alice 源码核验记录完整。",
                "--note", "Alice 短板说明。",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_h1.returncode, 0, msg=r_h1.stdout + r_h1.stderr)
            r_h2 = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "judge-bob",
                "--judge-model", "human",
                "--D1", "6.0", "--D2", "5.0", "--D3", "4.0",
                "--evidence", "人工评委 Bob 源码核验记录完整。",
                "--note", "Bob 短板说明。",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_h2.returncode, 0, msg=r_h2.stdout + r_h2.stderr)
            r_h1_dup = _run_submit([
                "--pack-dir", str(pack_dir),
                "--case-id", "case-01",
                "--judge-id", "reviewer-alice-20261129",
                "--judge-model", "human",
                "--D1", "7.0", "--D2", "6.0", "--D3", "4.0",
                "--evidence", "人工评委 Alice 换名重评尝试。",
                "--note", "Alice 重评短板。",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_h1_dup.returncode, 2, msg=r_h1_dup.stdout)

            # 查缺模式：用不同写法或仅靠非人工模型名查询，均能识别 case-01 已交且零泄露
            r_miss1 = _run_submit([
                "--pack-dir", str(pack_dir),
                "--judge-id", "geminiargon4",
                "--check-missing", "--json",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_miss1.returncode, 0, msg=r_miss1.stdout + r_miss1.stderr)
            p1 = json.loads(r_miss1.stdout)
            self.assertEqual(p1["submitted_cases"], ["case-01"])
            self.assertEqual(p1["missing_cases"], ["case-02"])

            r_miss2 = _run_submit([
                "--pack-dir", str(pack_dir),
                "--judge-id", "any-new-alias",
                "--judge-model", "Gemini_4_Argon-20261129",
                "--check-missing", "--json",
                "--review-log", str(log_path),
            ])
            self.assertEqual(r_miss2.returncode, 0, msg=r_miss2.stdout + r_miss2.stderr)
            p2 = json.loads(r_miss2.stdout)
            self.assertEqual(p2["submitted_cases"], ["case-01"])
            self.assertEqual(p2["missing_cases"], ["case-02"])

    def test_08_dedupe_latest_merges_renamed_same_judge(self) -> None:
        rows = [
            {
                "schema_version": 1,
                "review_id": "r-1",
                "created_at": "2026-11-29T10:00:00+08:00",
                "judge_id": "judge-gemini-4-argon",
                "judge_model": "gemini-4-argon",
                "pack_id": "pack-x",
                "case_id": "case-01",
                "D1": 5.0, "D2": 5.0, "D3": 4.0,
            },
            {
                "schema_version": 1,
                "review_id": "r-2",
                "created_at": "2026-11-29T10:05:00+08:00",
                "judge_id": "gemini-4-argon-20261129",
                "judge_model": "Gemini_4_Argon",
                "pack_id": "pack-x",
                "case_id": "case-01",
                "D1": 7.0, "D2": 6.5, "D3": 4.5,
            },
            {
                "schema_version": 1,
                "review_id": "r-3",
                "created_at": "2026-11-29T10:06:00+08:00",
                "judge_id": "judge-gemini-4-carbon",
                "judge_model": "gemini-4-carbon",
                "pack_id": "pack-x",
                "case_id": "case-01",
                "D1": 6.0, "D2": 6.0, "D3": 4.0,
            },
        ]
        used, dups = review_log.dedupe_latest(rows)
        self.assertEqual(dups, 1)
        self.assertEqual([r["review_id"] for r in used], ["r-2", "r-3"])
        agg = review_log.aggregate_reviews(used, mode="mean")
        self.assertEqual(agg[0]["judge_count"], 2)
        self.assertAlmostEqual(agg[0]["D"], 17.0, places=2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
