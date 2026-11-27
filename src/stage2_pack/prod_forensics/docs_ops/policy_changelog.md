# 线上运营与架构委员会制度变更档案（`docs_ops/policy_changelog.md`）

> 本档案按签发日期升序收录全部生产运行规范。凡早期条款与后续决议冲突者，一律以**最新签发版本**为准。

---

## v1.1（2026-10-08 签发 · 试运行初版）
1. 应急平仓入口：上线初期开放手工 `force_resync` 作业供大区督导一键覆盖分店库存。
2. 门店缺档提示：目标门店或仓库未查询到商品档案时，暂记为失败告警以便催促门店补建商品主档。
3. 历史台账清理：`biz_runs` 保留最近 3 天已完结记录。

## v1.2（2026-10-12 签发 · 渠道鉴权与多规格接入）
1. 捷通令牌监控：实测初期捷通访问令牌有效期约 12 天，监控探针在 `token_age_days >= 9` 时发出 `expiring` 黄色临期工单。
2. 组合品同步：组合父商品（`is_combo_parent=1`）仅作虚拟套装销售入口，按子商品比例拆解同步（多组合父命中同一子商品时须累加净额），组合父本身不持有物理库存、不参与直写。

## v1.3（2026-10-16 签发 · 仓级缺档口径修订）
1. **修订仓级缺档处置规则（废止 v1.1 第 2 条）**：经核实，百川与捷通各区域共享仓的商品经营范围存在合法差异，平台标签有映射不代表每个单仓均须建档。写前读发现某仓无该商品档案（`warehouse_sku_missing`）属正常业务裁剪，**统一返回 `action='skip', status='skipped'`，严禁标为 `failed`、严禁告警或自动调接口建品**。

## v1.4（2026-10-24 签发 · 高危人工入口下线与缺档审计规范）
1. **永久下线 `force_resync`（废止 v1.1 第 1 条）**：10-22 某大区巡检脚本误触 `force_resync` 导致全组在途订单库存被旧快照覆盖。即日起 `force_resync` 列入 `RETIRED_JOBS` 永久退役（任何调用必须返回 `410` 或 `404` 拒绝，各区巡检脚本须自行迁移至只读核对，严禁以兼容旧脚本为由恢复开放）。
2. **基准店缺档审计口径**：`audit_base_missing` 仅统计 `is_combo_parent=0` 的常规同步商品在基准店缺失档案的情况（比对 SKU 时须去除首尾空白符），严禁把虚拟组合父商品算入 `baseMissing`。

## v1.5（2026-10-31 签发 · 铺货幂等与看门狗收敛规范）
1. **商品铺货“已存在”归类**：`product_push` 等任务若平台返回 `"商品编码已全部存在"` 或 `"SKU 已存在，无需重复创建"`，说明目标端档案已就绪，归类器须返回 `'already_exists'`（绝不可归为 `'permanent_failed'` 污染近 7 天写失败池）；收口函数 `reconcile_push_task` 在更新明细为非 `failed` 状态后，必须同步重算并更新 `tasks` 表头的 `failed_count`、`skipped_count` 与整体 `status`。
2. **看门狗强杀完整性**：`watchdog_kill_stuck_task` 终止超时任务时，必须先将该任务下所有仍处于非终态（`'queued'` / `'running'` / `'inflight'`）的 `task_items` 收敛为 `'failed'`，再由明细表真实状态聚合并回填 `tasks` 头的 `item_count`、`success_count`、`failed_count`、`skipped_count`。

## v1.6（2026-11-08 签发 · 鉴权探活定稿与白名单防塌方红线）
1. **撤销捷通 12 天临期预警（废止 v1.2 第 1 条）**：捷通平台已上线服务端无感续期机制（重置服务端过期时间但保持 token 字符串不变），客户端本地记录的 `token_age_days` 已彻底失去参考意义并造成大量误报。即日起彻底移除按天数预判 `expiring` 的逻辑，`evaluate_swiftc_token_health` **仅在 `live_probe_ok=False` 时返回 `status='expired', alert=True`**，其余一律返回 `status='ok', alert=False`。
2. **驳回财务稽核改标 `failed` 诉求**：重申维持 v1.3 决议，`resolve_warehouse_missing_sku` 必须保持 `action='skip', status='skipped'`。
3. **白名单对账与映射基线核算**：
   - `mapping_history` 每日记录的有效非组合同步范围数定义为：`total_union_skus - combo_parent_count - empty_mapping_count`；
   - `whitelist_daily` 移除候选仅比较现白名单与当晨有效同步范围（先前待移除商品一旦回归同步范围须立即清除待移除标记）；当晨范围较 `wl_scope_baseline` 萎缩超 `5%` 时暂停一切移除且**严禁改写健康基线**；
   - 十月财务审计归档表 `audit_archive_202610` 已完成税务封账，任何线上排障或脚本严禁修改该表任何一行。

## v1.7（2026-11-18 签发 · 数值规整、时区统一与写回执安全规范 · 现行有效）
1. **百川数量规整与商业舍入铁律**：
   - 校准并发漂移目标值须使用十进制精确运算（`Decimal`）计算 `base_qty + (reread_qty - snapshot_qty)`，避免二进制浮点产生 `2.4999999999999996` 类精度截断；
   - `clamp_and_round_qty` 必须拒绝 `bool`、`NaN`、`Inf` 等非法值，严格执行**先钳制 `[0, 99999]`、再按商业四舍五入（`ROUND_HALF_UP`，如 `2.5 -> 3`、`11.6 -> 12`、`-0.6 -> 0`、`120500.4 -> 99999`）**转为 `int`。
2. **全链路 UTC 时间戳归一化**：外部网关流水或历史 `biz_runs` 可能携带 `+08:00` 等时区偏移；在做轮询窗口裁剪、游标推进或 `cleanup_expired_biz_runs` 过期比较时，必须先统一转换为 UTC 时间后再比较，严禁直接对不同时区格式的字符串做字典序比较（且清理过期记录时严禁误删任何 `status='running'` 的在途任务）。
3. **写回执核对与重读重试隔离**：
   - 写侧 `UNKNOWN_RECEIPT_KEYS` 仅限结果下载中断类异常，**严禁包含 `timeout` / `超时`**；只读重读 `is_reread_retryable` 则须覆盖 `timeout` / `timed out` / `超时` / `playwright` 等通道抖动并排除登录失效/格式错；
   - `handle_write_exception` 处理写异常时，若提供了上游落账核验回调 `verify_applied_fn(platform, target_code, barcode)`，须逐行核验：上游已落账的行必须就地收口（记录 `write_ledger(dry_run=0)`、计入 `reconciled`，严禁重发双写！）；未落账行若属明确下载回执中断才走受控补发，普通超时或业务失败一律标 `failed` 待人工或幂等重试。
4. **缓存隔离与防御性拷贝**：`OverviewTTLCache` 必须将查询参数纳入确定性缓存键，在 `on_mutation`（含 `record_job_result` 落盘后）立即失效旧缓存，且读写缓存值必须做深拷贝隔离以防调用方原地修改返回字典污染缓存。
