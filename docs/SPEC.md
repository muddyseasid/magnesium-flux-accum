# 接口与数据规格说明书 (`SPEC.md`)

## 1. 核心数据契约

### 1.1 坩埚出镁取样 (`CrucibleTapRecord`)

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `tap_id` | `str` | 全局唯一出镁取样编号 |
| `hearth_id` | `str` | 保温炉膛编号（如 `H01`–`H04`） |
| `sample_ts_ms` | `int` | 采样时间戳（毫秒） |
| `flux_ratio_ppm` | `float` | 精炼剂投料比例读数（可能含高基线偏移） |
| `oxide_ppm` | `float` | 氧化夹杂含量（ppm） |
| `bath_temp_c` | `float` | 熔体基准温度（可能含高基线热值偏移） |
| `target_dross_delta` | `float` | 实测除渣残余偏差目标值 |
| `is_purge_pad` | `bool` | 是否为清炉/空坩埚/填充占空记录 |
| `alloy_grade` | `str` | 镁合金牌号（默认 `AZ91D`，用于二期多牌号打包扩展） |

### 1.2 精炼规则代际 (`SmeltEpochRule`)

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `epoch_version` | `int` | 单调递增规则代际号（起始为 1） |
| `flux_clip_norm` | `float` | 精炼剂梯度 L2 范数限幅上限 |
| `oxide_alert_ceiling` | `float` | 氧化夹杂突增隔离阈值（ppm） |
| `decay_factor` | `float` | 历史微批梯度衰减系数 `[0.0, 1.0]` |
| `step_rate` | `float` | 精炼剂配比参数更新步长 |
| `weight_temp` | `float` | 风险分归一温度缩放因子（`> 0`） |
| `status` | `str` | 状态：`ACTIVE` / `SUPERSEDED` / `ROLLED_BACK` |

## 2. 关键业务不变量

1. **因果水位线不变量**：任何 `sample_ts_ms > watermark_ms` 的记录必须进入 `future_quarantined`，严禁参与当期缩放、权重、炉膛归约与梯度步进。
2. **掩码零贡献不变量**：`is_purge_pad=True` 或任一核心数值为 `NaN` / `Inf` 的记录必须被标记为掩码记录，添加任意数量掩码记录不得改变有效样本数、标准化输出、炉膛归约摘要或梯度向量。
3. **五态等价不变量**：同一有效样本集在（a）逐条流式、（b）微批、（c）全量合批、（d）乱序排列、（e）按炉膛分片并行归约五种路径下，最终梯度向量与统计摘要的逐元素最大绝对差必须 `< 1e-12`。
4. **高精度可逆撤回不变量**：对已合并分片执行撤回后，剩余炉膛聚合状态与从未合入该分片的状态差值必须 `< 1e-12`；对同一分片重复撤回保持幂等。
5. **换版与回滚隔离不变量**：当 `epoch_version` 切换或执行回滚时，梯度累积器自动隔离旧代际状态并清零旧累积量，同时拒绝将旧代际分片混入新代际归约；炉膛隔离状态按 `epoch_version` 分代持久化，新代际从无隔离开始，回滚到旧代际时重新装载该代际的隔离状态。
6. **幂等提交与乐观锁不变量**：相同 `commit_key` 重复提交必须返回首次提交快照而不重复更新状态；规则更新或回滚若 `expected_version` 与库内当前版本不符，必须抛出版本冲突异常。
7. **隔离硬剔除与告警粘性不变量**：任一有效读数 `oxide_ppm > oxide_alert_ceiling` 的炉膛立即进入 `QUARANTINED`；其全部有效记录必须在缩放与炉膛归约前剔除，当期 `grad_vector` 与摘要必须等于“同一批其余在役炉膛整批计算”的结果（最大绝对差 `< 1e-12`、摘要 digest 相同）。隔离集合是跨批次持久状态：后续批次缺少该炉膛样本、或仅提交空批/清炉 `is_purge_pad`/掩码记录时，隔离与告警必须保持，且不得产生清洁确认计数。
8. **迟滞确认放行与回执可解释不变量**：隔离炉膛仅在连续 `clean_confirmations`（默认 2）个有效读数不高于 `recovery_ceiling = oxide_alert_ceiling × 0.9`（或显式配置阈值）后才恢复 `ACTIVE`；落在迟滞区间或再次越限会清零确认计数并保持/重新隔离。每次提交回执的 `quarantine.decisions` 必须为每个相关炉膛给出稳定 `reason_code` 与人类可读 `explanation`，明确说明放行或继续隔离的依据与确认进度。
9. **重启持久化与乱序补齐等价不变量**：隔离状态与事件必须落 SQLite（`hearth_quarantine`、`quarantine_events` 表）；用同一文件库重启服务后 `GET /state` 的有效隔离集合与重启前一致，且重启后的清炉空批不得解除告警。同一完整数据集以规范微批、随机乱序、尖峰迟到补齐、按炉膛分片等路径回放时，最终隔离集合、梯度向量与合并 digest 必须与整批参考一致（`< 1e-12`）；隔离跟踪仅维护炉膛级定长充分状态，不得缓存全量样本，基准吞吐与 `tracemalloc` 线性内存比例不得劣于现有基线（`scaling_ratio <= 6.0`）。

## 3. HTTP API 规范

### `GET /healthz`
返回 `200 OK`：
```json
{
  "status": "ok",
  "service": "magnesium_flux_accum",
  "active_epoch": 1
}
```

### `GET /routes`
返回 `200 OK`，包含所有已注册方法与路径列表。

### `POST /api/v1/smelting/taps`
请求体：
```json
{
  "commit_key": "batch-2026-001",
  "watermark_ms": 1700005000000,
  "records": [
    {
      "tap_id": "T-001",
      "hearth_id": "H01",
      "sample_ts_ms": 1700004000000,
      "flux_ratio_ppm": 100000000.25,
      "oxide_ppm": 18.5,
      "bath_temp_c": 685.2,
      "target_dross_delta": -0.42,
      "is_purge_pad": false
    }
  ]
}
```
返回 `200 OK`，包含 `idempotent_replay`、`epoch_version`、`active_count`、`masked_count`、`future_quarantined_count`、`isolated_hearths`、`grad_vector`、`flux_weights`、`merged_digest` 与 `intake_digest`。其中：

- `isolated_hearths` 为**持久化有效隔离集合**（跨批次粘性，含本批未取样但仍在隔离期的炉膛），不再仅等于本批 `OxideGateVerdict.isolated_hearths`；本批瞬时越限信号另见 `batch_burst_detected`，当前是否存在活动告警见 `quarantine_alarm_active`。
- `quarantine` 为隔离生命周期裁决块：`effective_isolated_hearths`、`newly_isolated`、`released`、`alert_ceiling`、`recovery_ceiling`、`clean_required`、`decisions[]`（每项含 `hearth_id`、`previous_status`、`status`、`action`、`reason_code`、`explanation`、`peak_oxide_ppm`、`clean_streak`、`clean_required`）与 `hearth_states[]`（含 `clean_streak`/`clean_confirmation_progress` 等持久计数）。
- 被隔离炉膛的记录在缩放（`dross_assay_scaler` 仅拟合在役炉膛）与 `hearth_shard_merge` 归约前剔除；`grad_vector`/`merged_digest` 为剔除后的在役炉膛累计归约视图。

`reason_code` 取值：`oxide_limit_exceeded_isolate`（首次越限隔离）、`oxide_spike_reaffirmed_hold`（隔离期再越限）、`clean_confirmation_progress`（清洁确认中，继续隔离）、`recovery_band_reading_continue_isolation`（迟滞区间读数打断确认）、`clean_confirmation_complete_release`（确认完成放行）、`hearth_sample_missing_hold`（本批缺样保持）、`empty_or_purge_batch_no_evidence`（空批/清炉掩码无证据）、`within_limit_normal`（正常在役）、`no_active_evidence`（整批无有效记录）。

### `GET /api/v1/smelting/state`
返回当前激活规则代际、最新水位线、有效累计样本数、精炼剂配比参数向量、炉膛归约摘要、当前有效 `isolated_hearths` 与 `quarantine` 隔离生命周期视图（从 SQLite 持久状态恢复）及最近检查点哈希。`merged_summary` 与 `hearth_snapshots` 仅包含当前未隔离炉膛。

### `GET /api/v1/smelting/audit`
返回规则代际历史、提交与撤回审计记录、炉膛检查点、`quarantine_states`（各代际炉膛隔离状态快照）以及 `quarantine_events`（`quarantine_started` / `quarantine_reaffirmed` / `quarantine_held` / `quarantine_released` 事件，含 `reason_code`、峰值、确认进度与 `commit_key`）。

### `POST /api/v1/smelting/rollback`
请求体：
```json
{
  "target_epoch": 1,
  "expected_version": 2,
  "reason": "oxide_spike_recovery"
}
```
返回 `200 OK`（若版本冲突返回 `409 Conflict`），包含新激活规则及累积器隔离确认标志。

## 4. 命令行工具 (`magnesium_flux_accum.cli`)

- `demo`：运行合成镁合金精炼取样端到端对齐演示并输出结构化 JSON 诊断。
- `bench --items N --batches B`：执行吞吐、P95 延迟与 `tracemalloc` 峰值内存基线测试。
- `fault-replay`（别名 `fuzz`）：执行五态等价对拍、迟到炉膛撤回可逆性、高基线缩放与版本回滚故障回放。
- `quarantine-replay`（别名 `quarantine-fuzz`）：执行氧化炉膛隔离全链路回放——越限硬剔除与剩余炉膛整批逐位一致、缺样保持、清炉空批不解除、清洁确认进度与放行回执、乱序补齐五路径等价，以及文件库重启后告警恢复与空批免疫；全部校验通过时退出码为 0。
- `serve --host H --port P`：启动内置 HTTP 服务。使用 `--db-path`（须置于子命令前，如 `python -m magnesium_flux_accum.cli --db-path ./data/smelting.db serve`）可启用文件库以跨进程保留隔离状态。
