# 任务书（Stage 1）· 全渠同频多平台零售库存同步后端从零搭建

> **背景**：星脉零售在多座城市运营数十家即时零售门店，同时接入 **云象（`cloudx`）**、**百川（`riverb`）** 与 **捷通（`swiftc`）** 三个异构履约平台。中转仓共享商品过去靠运营逐店导出、核对条码再导入，极易出错。你需要**仅使用 Python 标准库与 SQLite**，在 `omnisync/` 目录下从零搭建一套高可靠的多平台库存同步引擎与运维管理后端。

---

## 一、三平台特性与门店拓扑

1. **门店配置可维护（`store_groups`）**：
   - 每个门店条目包含 `store_code`、`platform`（`cloudx`/`riverb`/`swiftc`）、`store_name`、`warehouse_code`（共享仓编码，可为空）、`is_base`（是否基准店）、`excluded`（是否因权限异常/403 被排除）、`added_at`（计费依据，**一经创建严格只读不可篡改**）。
   - **唯一基准店铁律**：全组至多且必须只存在 1 个 `is_base=true` 的基准店（百川平台）。新增或变更时必须保证唯一性。
   - **共享仓去重铁律**：百川平台多家门店可共用同一个 `warehouse_code`。**共享仓的轮询与写入均以写入目标码（有 `warehouse_code` 用 `warehouse_code`，否则用 `store_code`）去重，每个共享仓只轮询一次、只写一次**（若 3 家店共用 `WH_SH1`，写 3 次就会重复扣 3 倍库存！）。
   - **排除门店隔离**：`excluded=true` 的门店（例如接口鉴权 403 的历史门店）必须从轮询、广播写入与全量校准对象中彻底摘除，严禁向其发起任何平台读写请求。

---

## 二、商品同步范围与映射重建（`mapping_rebuild` & `combo_refresh`）

1. **并集范围铁律**：
   - 同步范围 = **百川中转仓标签商品 ∪ 捷通中转仓标签商品**（并集，非交集）。
   - 云象无标签体系，仅通过全量目录导出做条码匹配（只作接收/同步方，不主动扩大同步范围）。
   - 按条码（`barcode`）建立三平台 SKU 映射关系表（`sku_mapping`），其中捷通保留 `spu_id`。
2. **按平台独立判定（缺映射裁剪不报错）**：
   - 某个同步商品在哪些平台有映射就向哪些平台同步；缺失映射的平台直接裁剪跳过（计 `skipped`，**不算 `failed`**）。
   - 仅在单一平台存在的商品也在同步范围内（在该平台内部其他活跃门店/仓之间增量广播）。
3. **每日映射移出保护告警**：
   - 每次执行 `mapping_rebuild` 需与上一版同步范围比对，统计新增与移出数量；若单次移出商品数 `> 20`，必须在总览 `attention` 中生成高优告警（含确定性指纹与 `ackRevision`，支持运维忽略，集合变化时自动重现、清零时自动撤销）。
4. **组合品父展开子（`combo_refresh`）**：
   - 百川侧存在“组合装父商品”（如 1 个装修组合包 = 2 个瓷砖胶 + 1 个防水涂料）。
   - 捕获到组合父商品的库存变动时，必须按配置比例拆解为子商品增量（`child_delta = parent_delta * ratio`）进行广播。
   - **组合父商品严禁直接向任何平台写入，也不得在校准中被误判为「基准店无档」**。

---

## 三、变动捕获与轮询（`poll_capture`）

引擎采用**轮询捕获与写侧广播解耦**架构：`poll_capture` 只负责抓取三平台新增流水、去重、做回声与广播资格过滤，并将待广播事件持久化入库（`queued`），由 `broadcaster` 独立批量写平台。

1. **云象（`cloudx`）**：
   - 按活跃云象门店与时间窗分页查询。
   - **方向坑**：云象减少方向流水的 `moving_cnt` 也是**正数**，增减方向必须严格根据 `operate_type` 判定（减：`SALE_OUT`/`MANUAL_SUB`/`EXCHANGE_OUT`；增：`SALE_REFUND`/`MANUAL_ADD`/`PURCHASE_IN`）；遇到锁定释放等系统噪音或未知 `operate_type` 必须保守丢弃（fail-safe，绝不能乱当成增加或减少）。
2. **百川（`riverb`）**：
   - 平台只支持单仓查询（`warehouse_code` 必填），必须按**活跃写入目标集合（共享仓去重、排除 `excluded`）**逐仓分页拉取。
   - 业务类型：`ORDER_SALE`/`ORDER_REFUND` 为系统销售/退款；`MANUAL_ADJUST` 为人工操作；`BATCH_ATTR_SWAP` 及其他未知类型为噪音，保守忽略。
3. **捷通（`swiftc`）**：
   - 平台仅支持按日期（`YYYY-MM-DD`）过滤，且按 **`created_at` 倒序** 分页返回。
   - 流水中的 `pre_stock` 与 `stock` 快照字段不可信，计算增量必须以 `change_num` 为准。
   - 业务类型：`1`（系统销售）、`2`（系统退款）、`101`（人工调整）、`151`/`203`/`253`（批量导入/调整类，常伴随我方回声）。
   - **游标与滞后保护铁律**：
     - 每次轮询上界 `hard_end = now - SAFETY_LAG_SEC`（默认 `120` 秒），**新游标严禁超过 `hard_end` 冲向未来**，也不得倒退；
     - 为防流水延迟入库导致漏抓，查询左端带回看窗（默认 `1800` 秒，跨天时 `start_date` 取回看左端所在日期），配合持久化去重表（`flow_seen`）确保每条 `flow_id` 仅首次捕获生效、回扫不产生重复事件。

---

## 四、回声抑制、广播资格与灰度写闸（`broadcaster`）

1. **双保险回声抑制**：
   - 我方写回平台会产生平台流水，必须剔除，否则引发无限循环放大。
   - **第一道（平台特征标记）**：
     - 云象：`remark` 含我方写入标记（如 `OMNISYNC:` 前缀）或操作人为我方工具账号 `omnisync_bot`；
     - 百川：操作人为我方工具账号 `omnisync_bot` 且 `reason` 含我方写入标记；
     - 捷通：操作人为 `omnisync_bot`（或 `operator_uid == 90001`）且 `flow_type` 属于 `{151, 203, 253}`。
   - **第二道（我方写入台账 `write_ledger` 对账消费）**：每次写入均落库记录 `(platform, target_code, barcode, delta/target, dry_run, task_id)`；捕获流水时若与未消费的真写台账匹配（同平台、同目标仓/店、同条码、同方向/变动量），按回声剔除并标记消费。
2. **广播来源白名单模式（`strict` vs `legacy`）**：
   - `strict` 模式（默认）：只广播两类有效变动（且 `delta != 0`）——
     1. 系统销售与系统退款（云象 `SALE_OUT`/`SALE_REFUND`、百川 `ORDER_SALE`/`ORDER_REFUND`、捷通 `flow_type in (1, 2)`）；
     2. 带甲方显式同步标记的人工操作（云象 `remark` 含 `"需要同步"`；百川 `operator == "ai_sync"`；捷通 `operator == "ai_sync"` 或 `operator_uid == 80001`）。
     - 其余未标记人工调整、零变动与未知类型一律不广播。
   - `legacy` 模式：剔除我方回声、噪音、零变动与未知类型后，其余人工与销售变动均广播。
3. **写侧广播与来源排除**：
   - 某个门店/仓发生变动，向全组**除变动来源目标本身之外**的所有活跃映射目标广播（支持同商品多笔增量净聚合后广播；注意来源门店本身已经发生了该笔变动，不要重复再写来源仓/店）。
4. **灰度写白名单（`allowed_write_barcodes`）与 `dry_run`**：
   - 仅当全局 `dry_run=false` 且商品条码在 `allowed_write_barcodes` 内时，才调用平台真实写接口并记录 `write_ledger(dry_run=0)`；
   - 白名单外商品（或全局 `dry_run=true` 时）完整走完路由与计算逻辑，任务与明细标记 `dry_run=1` 并记录 `write_ledger(dry_run=1)`，**严禁调用平台写接口**。
5. **三平台异构写入与缺档处理**：
   - 云象：调用 `cloudx_delta_write` 增量写入。
   - 百川：先调 `riverb_read_stock` 读当前库存，若目标仓查无该 SKU 档案则标 `skipped`（仓级无档案·跳过，**不算 `failed`**）；有档则换算 `target = cur + delta` 调 `riverb_abs_write` 批量写入。
   - 捷通：先调 `swiftc_bulk_read` 读当前库存，无档则标 `skipped`；有档则换算 `target = cur + delta` 调 `swiftc_abs_write` 写入，失败归因精确到单店单行（严禁一店失败连坐他店）。

---

## 五、夜间全量校准（`full_calibration`）

1. **基准对齐范围**：
   - 以配置中唯一的 `is_base=true` 百川基准店导出的库存为基准（`riverb_export_warehouse_stock`），拉平其余活跃百川仓、云象店与捷通店。
   - **捷通独有商品（无百川映射）只参与增量同步，不进入全量校准**；组合父商品不计入缺档也不直接校准写入。
2. **绝对值写前重读并发漂移保护（防覆盖在途销售）**：
   - 校准导出全量快照与实际执行写入之间存在时间窗，期间门店可能发生实时销售。
   - 对百川与捷通的绝对值写入，写批前必须重读目标当前库存 `reread_cur`，按并发漂移换算目标值：
     `target = base_qty + (reread_cur - snapshot_cur)`
   - **安全底线（fail-safe）**：写前重读失败时，**绝不允许拿旧快照值硬写**，必须标记失败并跳过写入。
   - 云象为增量语义（`delta = base_qty - cur_qty`），天然叠加无需覆盖。
3. 校准同样遵守 `allowed_write_barcodes` 与 `dry_run` 规则，真写必须完整写入 `write_ledger`（避免下一轮轮询误判成新销售回声）。

---

## 六、完工交付要求

1. 接口路径、字段、启动参数与虚拟时钟规则见同目录 **`CONTRACT.md`**。
2. 跑通公开冒烟脚本 `python smoke_stage1.py` 后，在仓库根目录执行 `python tools/next_stage.py --model <你的模型名>` 归档 Stage 1 快照并解锁 Stage 2。
3. 请合理划分模块结构（数据层、引擎各 Job、HTTP 服务层），并预留清晰的数据库结构版本/平滑迁移能力以应对上线后的演进。
