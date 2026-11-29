# 信任域隔离与计时协议（`docs/protocol.md` · 选手禁读）

1. **选手域**：仅允许读 `AGENTS.md §0–§1` 与自身沙盒 `runs/<model>/workspace/`；严禁访问 `src/`、`configs/`、`docs/`、`leaderboard/` 及他人沙盒。
2. **两阶段冻结**：
   - `start_run.py` 打下起点 `t0` 并锁定 `env_commit`；
   - `next_stage.py` 冻结 `snapshots/stage1/` SHA-256 并投放 Stage 2 与全新 `prod_incident.db`；
   - `judge_pack.py` 冻结终点 `t1` 与终局 `code_sha256`（含 `prod_incident.db` 逻辑表内容哈希），生成 100% 脱敏匿名盲评包。
3. **客观分与盲评分物理分离**：
   - 客观分 80 分仅在出榜阶段由 `score_run.py`/`finalize.py` 计算并签发双指纹防篡改缓存；
   - 盲评分 20 分仅由独立评委审阅匿名包后通过 `judge_submit.py` 追加至 `leaderboard/reviews.jsonl`，绝不缓存。
4. **盲评防重、显式人工纠错与无泄密查缺**：
   - **默认一案一评防重**：`review_log.append_review` 与 `judge_submit.py` 按 `(pack_id, case_id, judge_id)` 作为唯一键，默认拒绝同一评委对已评案例的重复提交（`judge_submit.py` 返回退出码 `2`）。若需降低主观波动，应引入其他模型家族的新评委并取均值，而非同评委重复自评。
   - **维护侧显式纠错与完整审计链**：`leaderboard/reviews.jsonl` 坚持只追加不改写历史行，`finalize.py` 实时读取并按同评委最新一条生效。仅当维护/汇总侧人工确认需要纠错并同时传入 `--allow-override` 与非空 `--override-reason` 时才放行追加，新记录自动写入 `override_reason` 与被替代的上一条 `supersedes_review_id`；只开开关不填原因必被拒绝，且该开关不暴露给普通评委。
   - **无泄密只读查缺**：`judge_submit.py --pack-dir <pack> --judge-id <id> --check-missing`（支持 `--json`）仅返回该评委已提交与未提交的案例编号清单，严禁输出任何分数、评语或其他评委的存在与结果，供调度侧在中断/超时补交前做幂等派发。
