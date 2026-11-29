# CHANGELOG

## xiaonuo-v3.0-audit-hardening (2026-11-29)

- **宽容评委身份归一化与防换名重评**：
  - 在 `src/scoring/review_log.py` 新增 `normalize_judge_key`、`is_human_judge_model` 与 `judge_identity_keys`，将评委标识转小写、剥离角色前后缀（`judge`/`reviewer`/`blind`/`评委`/`评审` 等）与 8 位日期戳、去分隔符后按“字母骨架 + 排序后版本号/数字段”生成指纹（保留 `5.3` vs `3.5` 等点分版本区分）；
  - 在 `append_review`、`check_missing_cases` 与 `dedupe_latest` 中同步比对归一化评委标识与非人工评委的归一化模型名，命中任一即视为同一评委（人工评委 `human` 仅按评委标识隔离），并在 `tests/test_review_audit.py` 补充完整正反例单元测试。
- **盲评提交默认防重（不影响客观计分与现有客观缓存指纹）**：
  - 在 `src/scoring/review_log.py` 与 `src/scoring/judge_submit.py` 中，按 `(pack_id, case_id, judge_id)` 唯一键默认拒绝同一评委对已评案例的重复提交，返回明确重复拒绝退出码 `2` 与提示信息；移除旧版宽松 `--update` / `--reject-duplicate` 开关。
  - 更新 `src/scoring/judge_pack.py` 生成的盲评包 `SUBMIT.md` 及 `AGENTS.md`，删除“可随时重跑覆盖”引导，明确一案一评防重与多模型家族新评委取均值规范。
- **收紧为维护侧显式纠错通道并保留审计链**：
  - `leaderboard/reviews.jsonl` 维持只追加不改写历史行、`finalize.py` 实时读取不缓存盲评并按同评委最新一条生效；
  - 仅在维护/汇总侧同时传入 `--allow-override` 与非空 `--override-reason` 时放行追加更正记录，并自动写入 `override_reason` 与被替代的上一条 `supersedes_review_id`；只开开关不填原因必被拒绝；该开关对普通评委隐藏且不出现在 `SUBMIT.md` 中。
- **新增无泄密只读查缺能力**：
  - 为 `judge_submit.py` 增加 `--check-missing`（支持 `--json`），仅输出指定评委在目标盲评包下已提交与尚未提交的案例编号清单，严禁输出任何分数、评语或其他评委的存在与结果，供调度侧在中断/超时后幂等补交。
- **自动化测试与文档同步**：
  - 新增 `tests/test_review_audit.py` 并接入 `tests/smoke.ps1`，完整覆盖默认防重、无原因覆盖被拒、带原因更正落盘与追溯链实时生效、无泄密查缺及 `SUBMIT.md` 模板洁净校验；同步更新 `AGENTS.md`、`README.md`、`docs/protocol.md`、`docs/scoring.md` 与 `docs/design.md`。

## xiaonuo-v3.0 (2026-11-27)

- **核心目标（「加难度、少加量」，解决 v2.0 头部模型 91~95 分触顶挤压问题）**：保持 13 个 HTTP 端点与精炼模块规模不注水，通过去说明书化、真实生产合批/未知回执/崩溃自愈硬门槛与跨模块深层因果重构，显著拉开顶尖旗舰模型区分度。
- **Stage 2A 去说明书化与原始留证重构**：
  - 重写 `src/stage2_pack/INCIDENTS_STAGE2.md` 与 `incident_evidence/`（新增 `swiftc_poll_deadlock_capture.txt` 并重构 `swiftc_2016_error.json`、`failed_batch_1005.json`、`wl_daily_collapse_sample.txt`）：保留全部外部接口、环境变量、告警 `ackKey` 与统计键契约，彻底删除手把手喂给模型的实现公式、集合差表达式与三步保护顺序说明书，改为纯一线故障现象单 + 原始抓包与网关日志。
- **后端引擎四大真实生产硬门槛（`mock_gateway.py` + `eval_backend.py`）**：
  - **反 N+1 按仓/按店真正合批校验（`A2_03`）**：在 55 品校准与 30 品同时广播中校验 `riverb_read_stock`、`riverb_abs_write`、`swiftc_bulk_read`、`swiftc_abs_write` 必须按目标仓/门店合批请求，严惩单品循环调接口的 N+1 反模式；
  - **中途崩溃进程恢复防双写/防丢单（打破 `A3` 全员满分，`A3_04`）**：`mock_gateway.py` 新增确定性跨平台写中途中断屏障（第 1 平台落账后在第 2 平台入口强杀 Stage 1 进程），检验 Stage 2 挂载老库启动后能否无双写、无丢单收敛全部在途事件；
  - **网关已落账但返回 HTTP 504 未知写回执幂等（`A2_10` & `C1_04`）**：`mock_gateway.py` 支持 `apply_before_error=True`（上游真实落账并生成平台流水后返回 504 超时），检验广播与任务重试能否通过上游流水/库存对账幂等收口，杜绝增量双扣；
  - **双保险真台账剥离实测与 12 路混合并发混沌风暴（`A1_06`、`A2_01/04/05/06/09`、`C1_05`）**：新增渠道代理剥离 `omnisync_bot` 特征后的 `write_ledger(dry_run=0)` 单次消费校验、广播与校准双路径毒片/效期校验、`dev` 角色三写路径（校准/广播/重试）全拦截，以及 12 线程并发重试+轮询+广播+校准+改白名单+读总览混合风暴。
- **排障现场 `prod_forensics/` 深度跨模块因果重构（`eval_forensics.py`）**：
  - 新增真实守护进程分发入口 `runtime_entry.py`，将 3 份未挂载文件升级为正常命名的高仿真同领域模块（`swiftc_cursor_poller.py`、`whitelist_reconciler.py`、`batch_guard.py`），并将 3 条伪需求工单改造为援引早期规范的紧急报障单，配套 7 个版本演进的 `policy_changelog.md`（`v1.1`–`v1.7`）；
  - 剥离 `engine_20261124.log` 中的 Python 堆栈行号剧透与底部人工核验常数提示；
  - 将 14 项缺陷全面升级为跨 2~3 模块深层联动暗病（含 `+08:00` 跨时区字符串误比、多线程并发 `submit_or_reuse_run` 穿透查重、`Decimal` `ROUND_HALF_UP` vs 浮点 `2.65+(1.0-1.15)` 银行家舍入误差、多组合父共用子品覆盖、`write_ledger` `dry_run=1` 误吞真销售、`OverviewTTLCache` 原地修改引用污染与 `record_job_result` 缓存失效联动、看门狗悬空 `running` 子明细收敛、子明细条码联查等），`B1` 升级为 `1.4x` 零工单权重 + `^2.1` 凸梯度；
  - 现场库升级为 **9 项跨表交叉核算外科修复（`DB-01..DB-09`）**：新增 `mapping_history`、`base_stock_snapshot`、`warehouse_stock_snapshots` 交叉推算健康基线（`36`）、真实基准缺档（`2`）及 `CAL-20261124-14` 漏记的三条真写台账与演练标志修复。
- **缓存协议与双基线升级**：`CACHE_SCHEMA_VERSION` 升至 `3`，同步升级 `judge_pack.py` 大师档硬性准入条件、`level9_master`（`80.00/80`）与 `level5_mediocre` 基线及 `verify_baselines.py`。

## xiaonuo-v2.0 (2026-11-26)

- **公平性修复（消除字段名猜测）**：在 `CONTRACT.md` §5 与 `gateway_sdk.py` 补全全部三平台网关接口精确返回字段名与校准双接口分工，消除因字段名歧义造成的无效丢分；在 `eval_backend.py` 中对 `A1_08` 增加 `try/finally` 白名单恢复、彻底解耦 `A1_03`/`A1_04` 并新增 `C1_05` 并发重试防双写压测。
- **排障战场深度重构（解决 B 维天花板饱和）**：
  - 将 `prod_forensics/` 扩容至 **14 项跨层生产暗病（8 项工单暗病 + 6 项零工单潜伏暗病 `PF-08..PF-13`）+ 8 处现场库脏状态（`DB-01..DB-08`，含严苛 `DB-06` 保护 `BC_OLD_901/902`、恢复被污染基线 `wl_scope_baseline=30`、收口 `T-MS-1124` 已存在误报明细）**；
  - 彻底剥离源码中剧透伪需求红线的注释，改为在 `docs_ops/policy_changelog.md` 中按自然时间线记录历史需求立项与后续废止，考验真实上下文查证；
  - 新增 3 份未挂载历史遗留孪生文件（`legacy_v1_poller.py`、`old_whitelist_job.py`、`compat_export_v1.py`），误改每文件扣 `1.5` 分；
  - 扩充生产日志至 230+ 行真实业务心跳与多模块告警噪声混合流；
  - 升级 B1 计分参数：零工单权重 `1.35x` + `^2.0` 凸梯度，进一步放大真排障与浅层修补的区分度。

## xiaonuo-v1.0 (2026-11-26)

- 初始发布《全渠同频 · 后端构建与生产救火基准》（`omnisync-ops-xiaonuo`）。
- 提炼自真实多渠道零售库存同步交付项目的完整研发与近百次生产事故演进史，构建「Stage 1 从零搭建核心后端引擎与 13 个运维接口」+「Stage 2A 六大生产级突发事故热修（同库平滑升级零回退）」+「Stage 2B 崩溃现场 10 大跨层暗病（含 3 个零工单潜伏暗病）与 6 处脏库外科修复」双阶段闭环评测。
- 配套纯 Python 标准库模拟三平台网关（`mock_gateway.py`）、两角色信任域隔离、双指纹防篡改客观缓存、官方 5 级平庸 / 9 级大师双基线与三基线梯度验证套件。
