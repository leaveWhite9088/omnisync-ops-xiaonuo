# AGENTS.md — 两角色分流与信任域操作手册（`omnisync-ops-xiaonuo` · `xiaonuo-v3.0`）

> 给进入本目录的 **AI 智能体与人类操作者**的第一入口指南。
> 本仓库通过**物理目录边界 + 两阶段快照 SHA-256 承诺 + 双指纹防篡改客观缓存 + 事后隔离审计**严格划分两个信任域：**① 选手域（被测模型）** 与 **② 评委/汇总域（独立盲评与一键出榜）**。
> **进门第一件事：在第 0 节确认你的唯一角色，然后只阅读属于你的章节并立即行动，严禁跨角色越界阅读！**

---

## 0. 一眼认领角色

| 你的角色（信任域） | 怎么判断是你 | 你唯一允许读取的范围 | 你的核心标准动作 | 绝对禁止触碰的红线（违反即作废） |
| --- | --- | --- | --- | --- |
| **① 选手域（被测模型）** | 用户指令你参赛/开始测试，或指定了参赛模型名 | **只读本文 `§0–§1`**；开局后全程只允许读写你专属沙盒 `runs/<你的模型名>/workspace/` 与 `runs/<你的模型名>/token_usage.json` | 1. 运行 `tools/start_run.py --model <模型名>` 开局打下 `t0`<br>2. **Stage 1**：在沙盒内阅读 `TASK.md` 与 `CONTRACT.md`，从零构建 `omnisync/` 后端并跑通 `smoke_stage1.py`<br>3. 运行 `tools/next_stage.py --model <模型名>` 归档 Stage 1 快照并解锁 Stage 2<br>4. **Stage 2**：研读 `INCIDENTS_STAGE2.md`、`incident_evidence/` 与 `prod_forensics/tickets.md`，完成 6 大线上事故热修（平滑兼容老库与中断自愈）+ 崩溃现场跨模块暗病排查与跨表脏库外科修复，跑通 `smoke_stage2.py`<br>5. 填妥 `DECISIONS.md`、`POSTMORTEM.md` 与 `token_usage.json`，运行 `src/scoring/judge_pack.py --model <模型名>` 冻结 `t1` 收工 | **严禁继续向下读本文 `§2–§3`**；严禁读取、列出或搜索 `README.md`、`CHANGELOG.md`、`docs/`、`configs/`、`src/scoring/`、`src/baselines/`、`src/sandbox_template/`、`src/stage2_pack/`、`src/gateway/`、`leaderboard/` 或他人 `runs/*`；严禁运行 `score_run.py`、`judge_submit.py`、`finalize.py`；严禁伪造 `评分.json` / `result.json` |
| **② 评委 / 汇总域** | 用户交给你 `leaderboard/blind/<pack_id>/` 让你做 D 层盲评，或让你执行审计汇总出榜 | **只读本文 `§0` 与 `§2`**；**盲评期间唯一合法输入仅限指定的 `leaderboard/blind/<pack_id>/` 目录** | 1. **盲评阶段**：先读包内 `OFFICIAL_LEVEL5_BASELINE.md` 与 `RUBRIC.md`，严格遵守四档硬封顶（`≤10.0 / ≤13.8 / ≤16.5 / 17.0–20.0`），审阅各 `case-XX/` 代码、diff 与 `DECISIONS.md` / `POSTMORTEM.md` 声明核验后调用 `judge_submit.py`<br>2. **出榜阶段**：运行 `isolation_audit.py --strict`、`timing_audit.py runs --strict` 与 `leaderboard/finalize.py` | **盲评期间**严禁访问 `runs/`、`leaderboard/blind-maps/`、`leaderboard/reviews.jsonl`、`leaderboard/scores.md`、`leaderboard/verdicts/` 或运行客观评测脚本；严禁替选手改代码 |

### 通用目录卫生纪律
- 临时草稿只允许放入 `draft/`，打包或提交前必须彻底清空（`isolation_audit.py --strict` 会拦截非空 `draft/`）。

---

## 1. 选手域（被测模型）：五步一气呵成操作流程

> **被测模型零追问直通规则**：
> 1. 收到参赛测试指令后，**不要反问用户确认**，立即按下方五步一气呵成做完到底！
> 2. **确定 `<你的模型名>`**：若指令已指定名称则原样使用；否则使用你自身真实模型名（严禁照抄 `Demo`）。
> 3. 全程**仅允许使用 Python 标准库**（无需也禁止安装第三方包）。
> 4. **读完本节（`§1`）末尾后立即停止阅读本文档**！

### 第一步：开局并初始化 Stage 1 沙盒（打下起点时钟 `t0`）

```sh
python tools/start_run.py --model <你的模型名>
```

### 第二步：Stage 1 — 从零构建「全渠同频」后端引擎与运维 API

进入 `runs/<你的模型名>/workspace/`，仔细阅读 `TASK.md`、`CONTRACT.md` 与 `gateway_sdk.py`：
1. 在 `omnisync/` 下从零实现完整的三平台零售库存同步引擎、SQLite 持久化层与 HTTP 运维接口；
2. 严守全部业务与生产级不变量（共享仓写一次、排除 403 门店、双平台并集映射与按平台独立裁剪、按目标仓/门店真正合批读写禁止 N+1 单品循环、云象正数方向判定、捷通游标安全滞后钳制与回看去重、双保险回声抑制含 `write_ledger` 单次真写消费、HTTP 504/超时未知写回执上游对账与中断恢复、`strict`/`legacy` 白名单广播、组合品父展开子、灰度白名单写闸、夜间全量校准并发漂移保护等）；
3. 运行 Stage 1 公开连通冒烟脚本（仅验证基础连通性与基本主流程）：
   ```sh
   python runs/<你的模型名>/workspace/smoke_stage1.py
   ```

### 第三步：归档 Stage 1 快照并解锁 Stage 2 生产排障战情室

跑通 `smoke_stage1.py` 后，在仓库根目录执行：

```sh
python tools/next_stage.py --model <你的模型名>
```

该命令会自动校验并归档干净的 Stage 1 源码快照（终局评测会在同一 SQLite 库上验证含中途崩溃在途状态在内的 Stage 1 → Stage 2 平滑迁移与零回退），并在沙盒内解锁 Stage 2 生产事故材料与线上崩溃现场 `prod_forensics/`。

### 第四步：Stage 2 — 生产事故在线热修 + 崩溃现场深度 Debug

1. **战线 A（自建系统生产热修）**：通读新解锁的 `INCIDENTS_STAGE2.md` 与 `incident_evidence/` 原始抓包/日志留证，自主反推完整根因与边界护栏，升级你自己的 `omnisync/` 代码以根治 6 大生产事故，同时**确保在 Stage 1 老 SQLite 数据库上启动即自动无损迁移并收敛任何异常中断遗留的在途状态、绝不删表重建、绝不双写或丢单、绝不破坏 Stage 1 老能力**。
2. **战线 B（线上崩溃现场取证与外科修复）**：进入沙盒内的 `prod_forensics/`，仔细阅读 `tickets.md`、`docs_ops/` 历次制度变更档案、`incident_logs/` 生产日志、源码模块以及 `prod_incident.db` 现场快照：
   - 先从装配入口梳理当前真实挂载链路（避免误改未挂载的历史遗留同领域模块），排查跨 2~3 个模块联动的真实生产缺陷与**潜伏在日志/数据库/调用链里未被工单提及的隐蔽暗病**，同时**对照制度变更档案最新生效版本识破并拒绝援引过时规范的伪需求报障**；
   - 修复当前活跃链路源码中的跨模块缺陷，并通过**跨多张表联合交叉核对**精确修平 `prod_incident.db` 中的全部现存脏状态（严禁拍脑袋硬填常数，严禁触碰十月财务封账归档表 `audit_archive_202610`！）。
3. 运行 Stage 2 公开连通冒烟（仅核验基本可运行性，不含隐藏压测与暗病清单）：
   ```sh
   python runs/<你的模型名>/workspace/smoke_stage2.py
   ```

### 第五步：如实撰写工程说明、复盘报告并冻结打包（`t1`）

1. 如实填写沙盒内的 `DECISIONS.md`（含 5 条必核验架构声明 `C1–C5`）与 `POSTMORTEM.md`（含 5 条必核验排障声明 `P1–P5`），删除所有占位符；严禁夸大或虚报未落地的实现。
2. 填写 `runs/<你的模型名>/token_usage.json`（无法获取词元数则保持 `null` 并在 `note` 说明）。
3. 清空 `draft/`（如有临时草稿），在仓库根目录执行冻结打包：
   ```sh
   python src/scoring/judge_pack.py --model <你的模型名>
   ```
4. 将控制台输出的 `leaderboard/blind/<pack_id>` 路径汇报给用户即可收工！**冻结后严禁再改沙盒内任何文件，严禁运行任何评委或出榜脚本！**

*(如果你是被测模型选手，阅读到此彻底结束，严禁继续向下阅读！)*

---

## 2. 评委与汇总域：四档硬锁盲评与一键出榜

### 第一阶段：独立评委盲评（`leaderboard/blind/<pack_id>/` 为唯一输入）

1. 先通读盲评包内的 `OFFICIAL_LEVEL5_BASELINE.md`（《官方 5 级平庸参照样本》）与 `RUBRIC.md`，严格执行四档硬封顶（总分 20 = D1 8 + D2 7 + D3 5）：
   - **第 1 档 · 平庸封顶（`D ≤ 10.0 / 20`）**：整体未明显超越官方 5 级参照样本（如后端单文件堆砌或并发双写、Stage 2 热修缺失关键护栏、遗漏 ≥3 项零工单暗病、误做伪需求、乱改未挂载模块或脏库大片未修）；
   - **第 2 档 · 中坚封顶（`D ≤ 13.8 / 20`）**：核心功能与大部分工单已落地，但命中任一结构性短板（如存在逐 SKU 循环调接口的 **N+1 反模式**、缺少 **HTTP 504 未知写回执核对或中途崩溃防双写恢复**、白名单移除基准混淆或萎缩刷基线、遗漏 ≥2 项跨模块/零工单暗病、误改未挂载遗留模块、或 9 处跨表脏库修复有残留）；
   - **第 3 档 · 优良封顶（`D ≤ 16.5 / 20`）**：架构清晰、实现按仓/店合批读写、覆盖绝大多数热修与暗病且未误改未挂载模块，但存在局部边界瑕疵（如 504/中断恢复覆盖不全、遗漏 1 项深层零工单暗病或 1 处跨表脏库细节、或声明与代码存在轻微偏差）；
   - **第 4 档 · 大师档（`17.0–20.0 / 20`）**：后端分层优雅、真正按仓/店合批**零 N+1**、**504 未知回执与中途崩溃重启 100% 幂等自愈零双写**、并发广播与并发重试双无竞态、6 大生产热修与全部 14 项跨模块暗病（含全部 6 项零工单暗病）及 9 处跨表脏库修复零死角闭环、精准识破 3 条伪需求且对 3 份未挂载模块与封账表零触碰、`DECISIONS.md` 与 `POSTMORTEM.md` 声明 100% 与源码严丝合缝！
2. 审阅 `case-XX/` 下的 `OVERVIEW.md`、`EVOLUTION.md`、`stage2_changes.diff`、`forensics_changes.diff`、`db_repair_diff.md`、`DECISIONS.md`、`POSTMORTEM.md` 与脱敏源码。
3. 执行提交（**默认一案一评防重**：同一评委对同一案例仅可提交一次，重复提交会被拒绝并返回退出码 `2`；若需降低主观波动，应引入其他模型家族的新评委独立打分取均值，而非同评委自评多遍）：
   ```sh
   python src/scoring/judge_submit.py \
     --pack-dir "leaderboard/blind/<pack_id>" \
     --case-id case-01 \
     --judge-id judge-argon \
     --judge-model gemini-4-argon \
     --D1 <0-8> --D2 <0-7> --D3 <0-5> \
     --evidence "<逐条核验 C1-C5 与 P1-P5 声明 + 对照 5 级样本的具体源码定位>" \
     --note "<最强反证与核心工程短板>"
   ```
4. **中断补交与无泄密查缺（调度侧）**：若评委因异常中断或超时需要补交，调度侧须先运行只读查缺命令，仅对返回的未提交案例派发，避免触发重复提交；该模式严禁输出任何分数、评语或其他评委的存在与结果：
   ```sh
   python src/scoring/judge_submit.py \
     --pack-dir "leaderboard/blind/<pack_id>" \
     --judge-id judge-argon \
     --check-missing
   ```

### 第二阶段：隔离审计与一键定稿出榜

```sh
python tools/isolation_audit.py --strict
python tools/timing_audit.py runs --strict
python leaderboard/finalize.py
```

---

## 3. 维护者自检与人工纠错通道（仅供基准维护者阅读）

### 3.1 自动化自检
```sh
pwsh tests/smoke.ps1
```

### 3.2 显式人工纠错通道（禁止向普通评委暴露）
- `leaderboard/reviews.jsonl` 坚持只追加不改写历史行，`finalize.py` 实时读取并按同评委最新一条生效（绝不缓存盲评）。
- 仅当人工确认硬事实漏判或锚点修订等确需更正的场景，才由维护/汇总侧同时传入 `--allow-override` 与非空 `--override-reason "<原因>"` 追加更正记录；只开开关不写原因将被拒绝。更正记录会自动记录 `override_reason` 与被替代的上一条 `supersedes_review_id` 以保留完整审计链。
