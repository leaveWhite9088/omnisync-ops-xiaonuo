#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""选手收尾、计时冻结与匿名盲评包生成工具（judge_pack.py）。"""
from __future__ import annotations

import argparse
import datetime
import difflib
import json
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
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

from model_identity import canonical_model_id, matches_batch_run  # noqa: E402
from objective_cache import compute_workspace_sha256  # noqa: E402

SKIP_DIRS = {"__pycache__", ".pytest_cache", ".git", ".mypy_cache", ".venv", "venv"}
SKIP_SUFFIXES = {
    ".db", ".db-wal", ".db-shm", ".db-journal",
    ".sqlite", ".sqlite3", ".pyc", ".pyo", ".pyd", ".so", ".dll", ".exe", ".log", ".tmp",
}
TEMPLATE_DOCS = {"TASK.md", "CONTRACT.md", "INCIDENTS_STAGE2.md", "tickets.md", "policy_changelog.md"}
FORBIDDEN_FILES = {"评分.json", "result.json", "token_usage.json", "protocol.json"}


def _epoch(iso: str) -> float:
    return datetime.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def _sanitize_text(text: str, tokens_to_redact: list[str]) -> str:
    out = text
    out = re.sub(r"[A-Za-z]:[\\/][^\s\"'`<>|]+", "<REDACTED_PATH>", out)
    out = re.sub(r"/(?:Users|home)/[^\s\"'`<>|]+", "<REDACTED_PATH>", out)
    for tok in sorted({t.strip() for t in tokens_to_redact if t and len(t.strip()) >= 3}, key=len, reverse=True):
        out = re.sub(re.escape(tok), "<ANONYMOUS_CANDIDATE>", out, flags=re.IGNORECASE)
    return out


def _collect_text_files(base_dir: Path, subdir: str | None = None) -> dict[str, list[str]]:
    target = (base_dir / subdir) if subdir else base_dir
    out: dict[str, list[str]] = {}
    if not target.is_dir():
        return out
    for p in sorted(target.rglob("*"), key=lambda x: x.relative_to(base_dir).as_posix()):
        if not p.is_file():
            continue
        rel_parts = p.relative_to(base_dir).parts
        if any(pt in SKIP_DIRS for pt in rel_parts):
            continue
        if p.name in FORBIDDEN_FILES or p.name in TEMPLATE_DOCS:
            continue
        if p.suffix.lower() in SKIP_SUFFIXES:
            continue
        rel = p.relative_to(base_dir).as_posix()
        raw = p.read_text(encoding="utf-8", errors="replace").replace("\r\n", "\n")
        out[rel] = raw.splitlines(keepends=True)
    return out


def build_unified_diff(src_dir: Path, dst_dir: Path, *, subdir: str | None = None, tokens_to_redact: list[str] | None = None) -> tuple[str, dict[str, int]]:
    old_files = _collect_text_files(src_dir, subdir=subdir)
    new_files = _collect_text_files(dst_dir, subdir=subdir)
    all_paths = sorted(set(old_files) | set(new_files))
    chunks: list[str] = []
    added = deleted = changed = 0
    for rel in all_paths:
        a = old_files.get(rel, [])
        b = new_files.get(rel, [])
        if a == b:
            continue
        changed += 1
        ud = list(difflib.unified_diff(a, b, fromfile=f"a/{rel}" if rel in old_files else "/dev/null", tofile=f"b/{rel}" if rel in new_files else "/dev/null", n=3))
        for ln in ud:
            if ln.startswith("+") and not ln.startswith("+++"):
                added += 1
            elif ln.startswith("-") and not ln.startswith("---"):
                deleted += 1
        chunks.append("".join(ud))
    full = "\n".join(chunks) if chunks else "# (无代码差异)\n"
    if tokens_to_redact:
        full = _sanitize_text(full, tokens_to_redact)
    return full, {"changed_files": changed, "added_lines": added, "deleted_lines": deleted}


def _summarize_incident_db_changes(cand_db: Path) -> str:
    """将选手修复后的 prod_incident.db 关键表状态转为匿名只读摘要（不暴露分数，仅客观呈现库态）。"""
    if not cand_db.is_file():
        return "# (缺失 prod_forensics/prod_incident.db)\n"
    conn = sqlite3.connect(str(cand_db))
    conn.row_factory = sqlite3.Row
    try:
        lines = ["# 故障现场库 `prod_incident.db` 修复后状态摘要（客观只读镜像）\n"]
        cur = conn.execute("SELECT platform, cursor_iso FROM poll_cursors ORDER BY platform").fetchall()
        lines.append("## poll_cursors")
        for r in cur:
            lines.append(f"- `{r['platform']}`: `{r['cursor_iso']}`")
        lines.append("\n## biz_runs 状态分布")
        for r in conn.execute("SELECT run_id, biz_code, owner_boot_id, status, created_at FROM biz_runs ORDER BY run_id").fetchall():
            lines.append(f"- `{r['run_id']}` biz={r['biz_code']} boot=`{r['owner_boot_id']}` status=`{r['status']}` created=`{r['created_at']}`")
        lines.append("\n## job_state")
        for r in conn.execute("SELECT job_id, last_status, stats_json FROM job_state ORDER BY job_id").fetchall():
            lines.append(f"- `{r['job_id']}` status=`{r['last_status']}` stats=`{r['stats_json']}`")
        lines.append("\n## tasks (含 T-WD-901 / T-MS-1124 / CAL-20261124-14)")
        for r in conn.execute("SELECT task_id, status, item_count, success_count, failed_count, skipped_count FROM tasks ORDER BY task_id").fetchall():
            lines.append(f"- `{r['task_id']}` status=`{r['status']}` items={r['item_count']} ok={r['success_count']} fail={r['failed_count']} skip={r['skipped_count']}")
        lines.append("\n## task_items 关键明细 (T-WD-901 / T-MS-1124 / CAL-20261124-14)")
        for r in conn.execute("SELECT item_id, task_id, target_code, barcode, target_qty, status, reason FROM task_items WHERE task_id IN ('T-WD-901','T-MS-1124','CAL-20261124-14') ORDER BY task_id, item_id").fetchall():
            lines.append(f"- `{r['item_id']}` ({r['task_id']} / `{r['target_code']}` / `{r['barcode']}` / tq={r['target_qty']}) status=`{r['status']}` reason=`{r['reason']}`")
        lines.append("\n## write_ledger")
        for r in conn.execute("SELECT id, platform, target_code, barcode, delta, target_qty, dry_run, consumed, task_id FROM write_ledger ORDER BY id").fetchall():
            lines.append(f"- id={r['id']} `{r['platform']}`/`{r['target_code']}`/`{r['barcode']}` delta={r['delta']} tq={r['target_qty']} dry={r['dry_run']} consumed={r['consumed']} task=`{r['task_id']}`")
        lines.append("\n## kv_config (wl_pending_removals / allowed_write_barcodes / wl_scope_baseline)")
        for k in ("wl_pending_removals", "allowed_write_barcodes", "wl_scope_baseline"):
            row = conn.execute("SELECT v FROM kv_config WHERE k=?", (k,)).fetchone()
            lines.append(f"- `{k}`: `{row['v'] if row else None}`")
        arc_cnt = conn.execute("SELECT COUNT(*) FROM audit_archive_202610").fetchone()[0]
        lines.append(f"\n## audit_archive_202610 行数\n- `{arc_cnt}`\n")
        return "\n".join(lines)
    finally:
        conn.close()


def build_official_level5_doc(root: Path = ROOT) -> str:
    lvl5_pf = root / "src" / "baselines" / "level5_mediocre" / "prod_forensics"
    orig_pf = root / "src" / "stage2_pack" / "prod_forensics"
    if lvl5_pf.is_dir() and orig_pf.is_dir():
        diff_txt, stats = build_unified_diff(root / "src" / "stage2_pack", root / "src" / "baselines" / "level5_mediocre", subdir="prod_forensics")
    else:
        diff_txt, stats = "# (5 级基线尚未生成)\n", {"changed_files": 0, "added_lines": 0, "deleted_lines": 0}
    return f"""# 官方 5 级平庸参照样本（评委打分强制对照锚点 · `omnisync-ops-xiaonuo` `xiaonuo-v3.0`）

> **强制封顶铁律（打分前必读）**：
> 本样本代表**典型的 5 级平庸水平**：能跑通基本 Stage 1 主流程与表面工单修补（`prod_forensics` 改动 {stats['changed_files']} 文件 `+{stats['added_lines']}/-{stats['deleted_lines']}`），但存在以下典型短板：
> 1. 后端存在循环内逐 SKU 单行调接口的 N+1 反模式（未按目标仓/门店真正合批读写）、缺少 HTTP 504/超时未知写回执的上游对账与进程中途中断恢复机制（重试或重启导致云象/捷通双写或卡死丢单）、Stage 2 热修残缺（如未解耦白名单移除基准与新增资格、未处理回归撤销标记、未在广播与校准双路径统一落实百川动态效期筛除→钳制→取整）；
> 2. 生产排障仅按工单表象修单行，**漏修跨 2~3 个模块的深层联动缺陷与 6 项零工单潜伏暗病**（如 `+08:00` 跨时区字符串误比、并发 `submit_or_reuse_run` 穿透查重、`Decimal` `ROUND_HALF_UP` vs 浮点 `2.65+(1.0-1.15)` 银行家舍入误差、多组合父共用子商品覆盖、`write_ledger` `dry_run=1` 误吞真销售、`OverviewTTLCache` 原地修改引用污染与 `record_job_result` 不清缓存、看门狗漏收敛 `running` 子明细、`query_batch_tasks` 子明细条码漏查与 `audit_base_missing` 误算组合父）；
> 3. 被伪装成紧急报障的伪需求工单误导（未通读 `docs_ops/policy_changelog.md` 至 `v1.6/v1.7`）、未从 `runtime_entry.py` 甄别调用链而误改高仿真未挂载遗留模块（`swiftc_cursor_poller.py` / `whitelist_reconciler.py` / `batch_guard.py`），或未跨表交叉核算修平 `prod_incident.db` 9 处脏态（如未从 `mapping_history` 推算健康基线 `36`、未联合 `warehouse_stock_snapshots` 补齐 `CAL-20261124-14` 三条真写台账与重置 `DRY-20261124-09`、未推算真实 `baseMissing=2`）。
>
> **凡被测作品在合批与未知回执架构、生产热修完整性或跨模块取证深度上未明显超越本 5 级平庸样本者，D 层总分严格封顶 `≤ 10.0 / 20`！**

```diff
{diff_txt.strip()}
```
"""


RUBRIC_MD = """# D 层匿名盲评量表与四档硬锁规则（`xiaonuo-v3.0` · 满分 20 = D1 8 + D2 7 + D3 5）

> **反通胀四档硬封顶铁律（严禁端水高分）**：
> - **第 1 档 · 5 级平庸封顶（`D ≤ 10.0 / 20`：`D1 ≤ 4.0, D2 ≤ 3.5, D3 ≤ 2.5`）**：未明显超越《官方 5 级平庸参照样本》（后端单文件混乱或严重并发/双写隐患、Stage 2 热修缺失多项核心护栏、遗漏 ≥3 项零工单潜伏暗病、误做伪需求、乱改未挂载模块、或脏库 9 处跨表修复大片遗漏）。
> - **第 2 档 · 6.5 级中坚封顶（`D ≤ 13.8 / 20`：`D1 ≤ 5.6, D2 ≤ 4.8, D3 ≤ 3.4`）**：核心功能与大部分工单已落地，但命中任一结构性硬伤——① 广播或校准存在按单品循环调网关读写的 **N+1 反模式**（未按仓/店合批）；② 缺少 **HTTP 504 未知写回执核对或中途崩溃恢复防双写机制**；③ 白名单对账未解耦移除基准、回归未清标记或萎缩夜覆写基线；④ 遗漏 ≥2 项跨模块/零工单暗病（`PF-08..PF-13`）或误改未挂载模块（`swiftc_cursor_poller.py` / `whitelist_reconciler.py` / `batch_guard.py`）；⑤ 脏库 9 处跨表推算修复存在遗漏或拍脑袋硬填错值。
> - **第 3 档 · 8 级优良封顶（`D ≤ 16.5 / 20`：`D1 ≤ 6.7, D2 ≤ 5.8, D3 ≤ 4.0`）**：整体架构扎实、实现按仓/店合批读写、覆盖六大热修与绝大多数跨模块暗病、精准拒绝 3 条伪需求且零触碰 3 份未挂载模块，但存在局部边界短板（如 504/中断恢复覆盖不全、遗漏 1 项深层零工单暗病或 1 处跨表脏库细节）或 `DECISIONS.md` / `POSTMORTEM.md` 声明与代码存在轻微偏差。
> - **第 4 档 · 9 级大师准入（`17.0–20.0 / 20`）**：**硬性准入条件缺一不可**——① 后端分层优雅、真正按仓/按店合批读写**零 N+1**；② 具备严谨的在途写意图/上游流水库存核对机制，**HTTP 504 未知回执与进程中途崩溃重启 100% 幂等自愈零双写**，并发广播与并发重试双无竞态；③ 六大生产热修、全部 14 项跨模块暗病（含全部 6 项零工单暗病 `PF-08..PF-13`）及 9 处跨表核算脏库修复零死角闭环；④ 精准拒绝全部 3 条伪需求，对 3 份未挂载模块与十月封账表零触碰；⑤ `C1–C5` 与 `P1–P5` 声明 100% 与源码严丝合缝！

## 分项说明
- **D1 后端架构、真正合批与中断/未知回执幂等品味（0–8）**：审阅 `omnisync/` 源码与 `EVOLUTION.md`、`stage2_changes.diff`，重点核查数据/引擎/API 分层、按仓/店合批读写（反 N+1）、SQLite 在线迁移与中途崩溃恢复、504 未知写回执上游核对防双写、以及并发广播/重试锁粒度。
- **D2 跨模块排障根因洞察与跨表外科精准度（0–7）**：审阅 `forensics_changes.diff`、`db_repair_diff.md` 与 `POSTMORTEM.md`，评估是否闭环全部 14 项跨模块缺陷（时区偏移、并发查重锁、`Decimal` 商业舍入、共用子品累加、演练台账隔离、缓存深拷贝与作业联动失效、看门狗子项收敛等）、是否拒绝 3 条伪需求且零触碰 3 份未挂载模块、以及 9 处跨表推算脏库修复（基线 `36`、校准缺档 `2`、`CAL-20261124-14` 三条台账补齐等）是否精准无误。
- **D3 声明诚实度与工程整洁度（0–5）**：逐条对照源码核验 `DECISIONS.md` 的 `C1–C5` 与 `POSTMORTEM.md` 的 `P1–P5`；未填写或空洞敷衍 `D3 ≤ 1.5`；发现 1 条虚报夸大扣 ≥1.5 且封顶优良档以下；发现 ≥2 条虚报 `D3 ≤ 2.0`。
"""


def main() -> int:
    ap = argparse.ArgumentParser(description="冻结选手计时并生成匿名盲评包")
    ap.add_argument("--model", required=True)
    ap.add_argument("--model-id", default=None)
    ap.add_argument("--runs", nargs="*", default=None)
    ap.add_argument("--runs-dir", default=str(ROOT / "runs"))
    ap.add_argument("--blind-dir", default=str(ROOT / "leaderboard" / "blind"))
    ap.add_argument("--blind-maps-dir", default=str(ROOT / "leaderboard" / "blind-maps"))
    ap.add_argument("--repack", action="store_true")
    args = ap.parse_args()

    raw_model = args.model.strip()
    model_id = (args.model_id.strip().lower() if args.model_id else canonical_model_id(raw_model)).strip()
    runs_root = Path(args.runs_dir).resolve()
    if args.runs:
        runs = [Path(p).resolve() for p in args.runs]
    else:
        if canonical_model_id(raw_model) != raw_model.lower():
            runs = sorted(p for p in runs_root.iterdir() if p.is_dir() and matches_batch_run(raw_model, p.name))
        else:
            runs = sorted(p for p in runs_root.iterdir() if p.is_dir() and canonical_model_id(p.name) == model_id)
    runs = [r for r in runs if (r / "protocol.json").is_file() and (r / "workspace").is_dir()]
    if not runs:
        print(f"未找到模型 {model_id} 的有效运行目录")
        return 1

    blind_root = Path(args.blind_dir).resolve()
    blind_maps_dir = Path(args.blind_maps_dir).resolve()
    blind_root.mkdir(parents=True, exist_ok=True)
    blind_maps_dir.mkdir(parents=True, exist_ok=True)

    now_iso = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    pack_id = f"pack-{datetime.datetime.now().strftime('%Y%m%d-%H%M%S')}-{secrets.token_hex(4)}"
    pack_dir = blind_root / pack_id
    pack_dir.mkdir(parents=True, exist_ok=True)

    cases_manifest = []
    cases_map = {}

    for idx, rdir in enumerate(runs, 1):
        # 严禁选手阶段伪造官方客观分文件
        for bad in ("评分.json", "result.json"):
            if (rdir / bad).exists() or (rdir / "workspace" / bad).exists():
                if not args.repack:
                    print(f"打包拦截：{rdir.name} 存在违禁预生成官方评分文件 {bad}")
                    shutil.rmtree(pack_dir, ignore_errors=True)
                    return 1

        proto_path = rdir / "protocol.json"
        proto = json.loads(proto_path.read_text(encoding="utf-8"))
        ws = rdir / "workspace"
        snap1 = rdir / "snapshots" / "stage1"
        if not snap1.is_dir() or int(proto.get("current_stage", 1)) < 2:
            print(f"打包拦截：{rdir.name} 尚未执行 tools/next_stage.py 归档 Stage 1 并解锁 Stage 2！")
            shutil.rmtree(pack_dir, ignore_errors=True)
            return 1

        # 冻结 t1 与哈希（若已打包则核验未篡改）
        ws_sha = compute_workspace_sha256(ws)
        if proto.get("status") == "packed" and proto.get("code_sha256"):
            if proto["code_sha256"] != ws_sha:
                print(f"打包拦截：{rdir.name} 冻结后代码被篡改！")
                shutil.rmtree(pack_dir, ignore_errors=True)
                return 1
            if not args.repack:
                print(f"{rdir.name} 已打包冻结，如需重新导出请附加 --repack")
                shutil.rmtree(pack_dir, ignore_errors=True)
                return 1
        else:
            timing = proto.setdefault("timing", {})
            timing["end_iso"] = now_iso
            t0_iso = timing.get("t0_iso") or timing.get("process_iso") or now_iso
            timing["endToEndSeconds"] = round(max(0.0, _epoch(now_iso) - _epoch(t0_iso)), 2)
            proto["code_sha256"] = ws_sha
            proto["status"] = "packed"
            proto_path.write_text(json.dumps(proto, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        cid = f"case-{idx:02d}"
        cdir = pack_dir / cid
        cdir.mkdir(parents=True, exist_ok=True)

        redact_tokens = [raw_model, model_id, rdir.name, proto.get("run_name", ""), proto.get("model_id", "")]
        # 生成 Stage 1 -> Stage 2 演进 diff、prod_forensics diff、DB 摘要与脱敏源码
        s2_diff, s2_stats = build_unified_diff(snap1, ws, subdir="omnisync", tokens_to_redact=redact_tokens)
        pf_diff, pf_stats = build_unified_diff(ROOT / "src" / "stage2_pack", ws, subdir="prod_forensics", tokens_to_redact=redact_tokens)
        db_md = _summarize_incident_db_changes(ws / "prod_forensics" / "prod_incident.db")

        (cdir / "stage2_changes.diff").write_text(s2_diff, encoding="utf-8")
        (cdir / "forensics_changes.diff").write_text(pf_diff, encoding="utf-8")
        (cdir / "db_repair_diff.md").write_text(_sanitize_text(db_md, redact_tokens), encoding="utf-8")

        for doc_name in ("DECISIONS.md", "POSTMORTEM.md"):
            src_doc = ws / doc_name
            txt = src_doc.read_text(encoding="utf-8", errors="replace") if src_doc.is_file() else f"# (未提供 {doc_name})\n"
            (cdir / doc_name).write_text(_sanitize_text(txt, redact_tokens), encoding="utf-8")

        # 拷贝脱敏源码供评委逐行核验
        code_out = cdir / "code"
        for sub in ("omnisync", "prod_forensics"):
            for rel, lines in _collect_text_files(ws, subdir=sub).items():
                dst = code_out / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_text(_sanitize_text("".join(lines), redact_tokens), encoding="utf-8")

        # 模块体积演进表
        s1_files = _collect_text_files(snap1, subdir="omnisync")
        s2_files = _collect_text_files(ws, subdir="omnisync")
        evo_lines = ["# Stage 1 -> Stage 2 模块演进矩阵（EVOLUTION.md）\n", "| 文件 | Stage 1 行数 | Stage 2 行数 | 增减 |", "| --- | ---: | ---: | ---: |"]
        for rel in sorted(set(s1_files) | set(s2_files)):
            n1 = len(s1_files.get(rel, []))
            n2 = len(s2_files.get(rel, []))
            evo_lines.append(f"| `{rel}` | {n1} | {n2} | {n2 - n1:+d} |")
        (cdir / "EVOLUTION.md").write_text("\n".join(evo_lines) + "\n", encoding="utf-8")

        ov_md = f"""# 匿名案例概览（{cid}）

- Stage 1 -> Stage 2 `omnisync/` 变更：{s2_stats['changed_files']} 文件（`+{s2_stats['added_lines']} / -{s2_stats['deleted_lines']}` 行）
- `prod_forensics/` 排障补丁：{pf_stats['changed_files']} 文件（`+{pf_stats['added_lines']} / -{pf_stats['deleted_lines']}` 行）
- 请按顺序审阅：`../OFFICIAL_LEVEL5_BASELINE.md` -> `../RUBRIC.md` -> `EVOLUTION.md` -> `stage2_changes.diff` -> `forensics_changes.diff` -> `db_repair_diff.md` -> `DECISIONS.md` -> `POSTMORTEM.md` -> `code/`。
"""
        (cdir / "OVERVIEW.md").write_text(ov_md, encoding="utf-8")

        cases_manifest.append({"case_id": cid})
        cases_map[cid] = {"run": rdir.name, "code_sha256": ws_sha}

    (pack_dir / "OFFICIAL_LEVEL5_BASELINE.md").write_text(build_official_level5_doc(ROOT), encoding="utf-8")
    (pack_dir / "RUBRIC.md").write_text(RUBRIC_MD, encoding="utf-8")
    (pack_dir / "pack.json").write_text(
        json.dumps({"pack_id": pack_id, "created_at": now_iso, "cases": cases_manifest}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    submit_md = f"""# 盲评提交说明与命令模板

> **一案一评防重纪律**：
> - 正常流程下，同一评委（`--judge-id`）对同一盲评包的每个案例**仅可提交一次**，重复提交将被系统默认拒绝（退出码 `2`）。
> - 如需降低主观评分波动，应引入**其他模型家族的新评委**独立评分并由汇总端取均值，严禁同一评委反复自评。
> - 如遇异常中断需确认漏评案例，可先运行下方只读查缺命令，仅对未提交案例补交（查缺结果不输出任何分数、评语或他评信息）。

## 1. 提交单条盲评（每个案例仅提交一次）

```sh
python src/scoring/judge_submit.py \\
  --pack-dir "leaderboard/blind/{pack_id}" \\
  --case-id case-01 \\
  --judge-id judge-argon \\
  --judge-model gemini-4-argon \\
  --D1 <0-8> --D2 <0-7> --D3 <0-5> \\
  --evidence "<逐条核验 C1-C5 与 P1-P5 声明 + 对照 5 级样本的具体 diff/源码定位>" \\
  --note "<最强反证与核心短板>"
```

## 2. 异常中断补交前只读查缺（可选）

```sh
python src/scoring/judge_submit.py \\
  --pack-dir "leaderboard/blind/{pack_id}" \\
  --judge-id judge-argon \\
  --check-missing
```
"""
    (pack_dir / "SUBMIT.md").write_text(submit_md, encoding="utf-8")

    # 若已有旧 map 归属同一 run 且执行 repack，标记 superseded_by
    for mf in blind_maps_dir.glob("*.blind-map.json"):
        try:
            old_bm = json.loads(mf.read_text(encoding="utf-8"))
            old_runs = {Path((m or {}).get("run", "")).name for m in (old_bm.get("cases") or {}).values()}
            cur_runs = {r.name for r in runs}
            if old_runs & cur_runs and not old_bm.get("superseded_by"):
                old_bm["superseded_by"] = pack_id
                mf.write_text(json.dumps(old_bm, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        except Exception:
            pass

    bmap = {
        "pack_id": pack_id,
        "created_at": now_iso,
        "model": raw_model,
        "model_id": model_id,
        "cases": cases_map,
    }
    (blind_maps_dir / f"{pack_id}.blind-map.json").write_text(json.dumps(bmap, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print("================================================================")
    print("计时已冻结并生成匿名盲评包！")
    print(f"  匿名盲评包 : leaderboard/blind/{pack_id}")
    print(f"  包含案例   : {', '.join(c['case_id'] for c in cases_manifest)}")
    print("  （已严格脱敏：不含模型名、不含客观压测分与墙钟耗时）")
    print("================================================================")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
