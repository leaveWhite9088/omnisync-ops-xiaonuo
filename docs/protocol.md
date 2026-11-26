# 信任域隔离与计时协议（`docs/protocol.md` · 选手禁读）

1. **选手域**：仅允许读 `AGENTS.md §0–§1` 与自身沙盒 `runs/<model>/workspace/`；严禁访问 `src/`、`configs/`、`docs/`、`leaderboard/` 及他人沙盒。
2. **两阶段冻结**：
   - `start_run.py` 打下起点 `t0` 并锁定 `env_commit`；
   - `next_stage.py` 冻结 `snapshots/stage1/` SHA-256 并投放 Stage 2 与全新 `prod_incident.db`；
   - `judge_pack.py` 冻结终点 `t1` 与终局 `code_sha256`（含 `prod_incident.db` 逻辑表内容哈希），生成 100% 脱敏匿名盲评包。
3. **客观分与盲评分物理分离**：
   - 客观分 80 分仅在出榜阶段由 `score_run.py`/`finalize.py` 计算并签发双指纹防篡改缓存；
   - 盲评分 20 分仅由独立评委审阅匿名包后通过 `judge_submit.py` 追加至 `leaderboard/reviews.jsonl`，绝不缓存。
