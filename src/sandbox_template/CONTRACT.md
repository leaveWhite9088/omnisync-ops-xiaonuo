# 通信与运行契约（CONTRACT.md · Stage 1）

> 本契约锁定**启动方式、虚拟时钟协议、HTTP 路由与 JSON 响应形态**，确保统一自动化测试引擎可对接任意实现。业务逻辑与不变量见 `TASK.md`，本文件不赘述实现算法。

---

## 1. 服务启动与环境约定

选手实现必须提供 `omnisync/app.py`，支持以下命令行启动方式（仅用 Python 标准库）：

```sh
python -m omnisync.app --db <sqlite_path> --gateway <http://127.0.0.1:PORT> --host 127.0.0.1 --port <PORT>
```

同时支持环境变量（命令行参数优先级高于环境变量）：
- `OMNISYNC_DB_PATH`：SQLite 数据库文件路径（服务启动时若文件不存在则建表；若已存在老库则**无损平滑迁移并收敛任何异常中断遗留的在途状态，严禁删表清空既有数据**）。
- `OMNISYNC_GATEWAY_URL`：三平台模拟网关基地址，传给 `gateway_sdk.GatewayClient(base_url)`。
- `OMNISYNC_ROLE`：运行角色，`prod`（默认）或 `dev`。

### 虚拟时钟协议（关键）
为了支持确定性回放与跨天/滞后测试，**任意 HTTP 请求都可能携带请求头 `X-Mock-Now`**（ISO-8601 UTC 字符串，例如 `2026-11-20T10:15:00Z`）。
- 若请求携带 `X-Mock-Now`，本次请求及触发的 Job 必须以该时间戳作为当前时间 `now`；
- 若未携带，则取系统当前 UTC 时间。

---

## 2. 统一响应包络

- 成功响应：HTTP `200`（创建资源可返回 `200` 或 `201`），JSON 为：
  ```json
  {"code": 0, "data": ...}
  ```
- 校验失败/业务拒绝/未找到：对应 HTTP `400` / `404` / `409`，JSON 为：
  ```json
  {"code": 400, "error": "清晰错误说明"}
  ```

---

## 3. HTTP 接口清单（13 个端点）

### 3.1 健康与运行配置
1. **`GET /api/health`**
   - 返回 `data`: `{"ok": true, "role": "prod", "db_ready": true}`
2. **`GET /api/config`** / **`PUT /api/config`**
   - 字段：`{"broadcast_mode": "strict"|"legacy", "dry_run": bool}`
   - 初始默认值：`broadcast_mode="strict"`，`dry_run=false`（实际写入仍受 `allowed_write_barcodes` 白名单约束）。
   - `PUT /api/config` 支持部分字段更新并返回更新后完整配置；非法 `broadcast_mode` 返回 `400`。

### 3.2 门店同步组配置
3. **`GET /api/store-groups`**
   - 返回 `data`: `{"items": [{"store_code", "platform", "store_name", "warehouse_code", "is_base", "excluded", "added_at"}]}`
4. **`POST /api/store-groups`**
   - 请求体：`{"store_code": str, "platform": "cloudx"|"riverb"|"swiftc", "store_name": str, "warehouse_code": str|null, "is_base": bool, "excluded": bool, "added_at": str (可选)}`
   - 约束：
     - `store_code` 全局唯一（重复返回 `409` 或 `400`）；
     - 若 `is_base=true` 但已存在另一家 `is_base=true` 的门店，返回 `400` 拒绝（除非先取消原基准店）；且只有 `riverb` 平台门店允许设为基准店；
     - 缺省 `added_at` 自动写入当前时间。
5. **`PATCH /api/store-groups/{store_code}`**
   - 可更新字段：`store_name`、`warehouse_code`、`is_base`、`excluded`。
   - **硬约束**：`added_at` 为计费只读字段；若请求体尝试修改 `added_at` 为不同值，必须返回 `400` 拒绝且不得修改库中 `added_at`！

### 3.3 写白名单
6. **`GET /api/write-allowlist`**
   - 返回 `data`: `{"barcodes": [str, ...], "count": int, "updated_at": str|null, "operator": str|null}`
7. **`PUT /api/write-allowlist`**
   - 请求体：`{"barcodes": [str, ...], "operator": str}`
   - 去重并保持稳定排序落库，返回更新后的 `data`。

### 3.4 总览与告警
8. **`GET /api/overview`**
   - 返回 `data`:
     ```json
     {
       "role": "prod",
       "jobs": {
         "<job_id>": {
           "job_id": "...",
           "enabled": true,
           "last_status": "ok|failed|never|skipped",
           "last_run_at": "ISO|null",
           "last_message": "...",
           "stats": {}
         }
       },
       "skuScope": {
         "total": 0,
         "riverbTagged": 0,
         "swiftcTagged": 0,
         "allThree": 0
       },
       "allowlistCount": 0,
       "attention": [
         {
           "ackKey": "mapping-removal-spike",
           "ackRevision": "12位指纹",
           "severity": "high|mid",
           "title": "...",
           "message": "...",
           "count": 25,
           "acked": false
         }
       ]
     }
     ```
9. **`POST /api/overview/attention/ack`**
   - 请求体：`{"ackKey": str, "ackRevision": str}`
   - 忽略指定版本的告警后，只要集合指纹不变，后续 `GET /api/overview` 中该条目 `acked=true`（或不再作为未处理告警弹出）；一旦告警内容集合变化生成新 `ackRevision`，自动重新浮现（`acked=false`）。

### 3.5 任务流水与重试
10. **`GET /api/tasks`**
    - 支持查询参数：`type`（`broadcast`|`calibration`）、`status`（`queued`|`success`|`partial`|`failed`|`skipped`）、`platform`、`barcode`、`trigger`（`schedule`|`manual`）——多条件**同时生效（AND 组合）**。
    - 当传入 `barcode` 参数时，若广播或校准按多商品合批创建任务头（`tasks.barcode` 为空或汇总值），只要 `tasks.barcode` 匹配**或**该任务旗下 `task_items` 含有该 `barcode` 均须命中返回。
    - 返回 `data`: `{"items": [{"task_id", "type", "trigger", "platform", "barcode", "status", "item_count", "success_count", "failed_count", "skipped_count", "dry_run", "message", "created_at"}], "total": int}`
11. **`GET /api/tasks/{task_id}/items`**
    - 返回 `data`: `{"items": [{"item_id", "task_id", "platform", "store_code", "warehouse_code", "barcode", "sku_id", "delta", "target_qty", "status", "reason", "dry_run"}]}`
12. **`POST /api/tasks/{task_id}/retry`**
    - 仅重试该任务下 `status == "failed"` 的明细行（若前次因 HTTP 504/超时导致回执未知且核对上游已实际生效，则直接幂等收口为 `success` 并补记 `write_ledger`，严禁重复扣减），重算并更新任务头状态与计数，返回更新后的任务摘要。

### 3.6 引擎任务控制与触发
13. **`POST /api/jobs/{job_id}/run`**、**`POST /api/jobs/{job_id}/pause`**、**`POST /api/jobs/{job_id}/resume`**
    - Stage 1 必须支持的 `job_id`：`mapping_rebuild`、`combo_refresh`、`poll_capture`、`broadcaster`、`full_calibration`（未知 `job_id` 返回 `404`）。
    - `POST /api/jobs/{job_id}/run` 可选请求体：`{"trigger": "manual"|"schedule", "budget_sec": float, "force": bool}`。
      - 当 Job 已被 `pause` 且 `trigger == "schedule"` 时，跳过执行并返回 `{"ok": true, "skipped": true, "reason": "paused"}`；`trigger == "manual"`（默认）仍可手动触发执行。
      - 返回 `data`: `{"job_id": str, "status": "ok"|"failed"|"skipped", "message": str, "stats": {...}}`
    - 建议同时提供只读诊断端点 `GET /api/write-ledger`（返回 `{"items": [{"id", "platform", "target_code", "barcode", "delta", "target_qty", "dry_run", "consumed", "task_id", "created_at"}]}`）以便核对真写与演练台账。

---

## 4. 关键参数默认值（可通过环境变量覆写以便测试）

| 环境变量 | 默认值 | 含义 |
| --- | --- | --- |
| `OMNISYNC_POLL_MAX_FLOWS` | `200` | 单轮单平台采集上限 |
| `OMNISYNC_SAFETY_LAG_SEC` | `120` | 轮询游标安全滞后秒数（`hard_end = now - lag`） |
| `OMNISYNC_SWIFTC_LOOKBACK_SEC` | `1800` | 捷通迟到补扫回看窗秒数 |
| `OMNISYNC_MAPPING_REMOVAL_THRESHOLD` | `20` | 单日映射移出触发告警的阈值 |
| `OMNISYNC_WL_DAILY_ADD_CAP` | `30` | （如实现每日对账）每晚新增上限 |
| `OMNISYNC_WL_SHRINK_PCT` | `0.05` | （如实现每日对账）范围萎缩保护阈值 |

---

## 5. 网关 SDK 返回数据结构契约（`gateway_sdk.GatewayClient`）

为避免字段名猜测，网关各接口返回的 JSON 负载字段精确锁定如下（具体业务语义、合批要求与坑点见 `TASK.md`）：

| SDK 方法 | 返回关键结构与字段 |
| --- | --- |
| `cloudx_export_catalog()` | `{"ok": true, "items": [{"barcode", "sku_id", "name"}]}` |
| `riverb_export_tagged()` | `{"ok": true, "items": [{"barcode", "sku_id", "name", "is_combo_parent": bool}]}` |
| `swiftc_export_tagged()` | `{"ok": true, "items": [{"barcode", "sku_id", "spu_id", "name"}]}` |
| `riverb_export_combo_relations()` | `{"ok": true, "relations": [{"parent_barcode", "parent_sku", "child_barcode", "child_sku", "ratio": int}]}` |
| `cloudx_poll_flows(...)` | `{"ok": true, "flows": [{"flow_id", "store_code", "sku_id", "barcode", "operate_type", "moving_cnt", "remark", "operator", "created_at"}], "has_more": bool}` |
| `riverb_poll_flows(...)` | `{"ok": true, "flows": [{"flow_id", "warehouse_code", "sku_id", "barcode", "biz_type", "change_qty", "operator", "reason", "created_at"}], "has_more": bool}` |
| `swiftc_poll_flows(...)` | `{"ok": true, "flows": [{"flow_id", "store_code", "sku_id", "barcode", "flow_type": int, "change_num": int, "pre_stock", "stock", "operator", "operator_uid": int, "created_at"}], "has_more": bool}` |
| `cloudx_read_stock(store_code)` | `{"ok": true, "items": [{"sku_id", "barcode", "qty"}]}` |
| `riverb_export_warehouse_stock(warehouse_code)` | 校准初始全仓快照：`{"ok": true, "items": [{"sku_id", "barcode", "qty", "is_batch_managed", "shelf_life_days"}]}` |
| `riverb_read_stock(warehouse_code, sku_ids)` | 按仓批量实时重读（须显式传该仓待读 `sku_ids` 列表）：`{"ok": true, "items": [{"sku_id", "barcode", "qty", "is_batch_managed", "shelf_life_days"}]}` |
| `swiftc_bulk_read(store_code, sku_codes, page_size=50)` | 按店批量读库存：`{"ok": true, "items": [{"sku_id", "spu_id", "barcode", "qty"}]}` |
| `cloudx_delta_write(rows, reason)` | 批量入参行 `{"store_code", "sku_id", "barcode", "delta"}`；返回 `{"ok": true, "row_results": [{"store_code", "sku_id", "barcode", "ok": bool, "error"?}]}` |
| `riverb_abs_write(rows, reason, operator)` | 批量入参行（单批 `≤ 500` 行）`{"warehouse_code", "sku_id", "barcode", "target_qty"}`；返回 `{"ok": true, "row_results": [{"warehouse_code", "sku_id", "barcode", "ok": bool, "error"?}]}` |
| `swiftc_abs_write(rows, operator, operator_uid)` | 批量入参行 `{"store_code", "sku_id", "spu_id", "barcode", "target_qty"}`；返回 `{"ok": true, "row_results": [{"store_code", "sku_id", "barcode", "ok": bool, "error"?}]}` |

> **校准阶段调用约定**：夜间全量校准先调用 `riverb_export_warehouse_stock` 获取基准店与各目标仓初始快照（`snapshot_cur`），写入百川前必须再调用 `riverb_read_stock` 按仓批量执行写前实时重读（`reread_cur`）以抵御并发销售漂移。
