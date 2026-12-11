# 系统设计文档 (`DESIGN.md`)

## 1. 背景与工程目标

镁合金熔炼保温炉在精炼除渣阶段需要持续采样多个保温炉膛（如 `H01`–`H04`）的熔剂投料比、氯盐残留、炉温基线及氧化夹杂率，并据此微调下一周期的精炼剂配比参数。现场采集网络存在乱序到达、分片大小波动、清炉/空坩埚占空行以及迟到样本纠偏等情况。

本系统旨在解决以下核心工程问题：

1. **执行形态无关的数值一致性**：无论上游将同一批出镁样本按逐条、微批、合批、乱序还是按炉膛分片切分提交，最终产出的中心化统计量、炉膛归约充分统计量及精炼剂配比梯度必须保持高精度一致（最大绝对误差 `< 1e-12`）。
2. **高基线与极端工况下的数值稳定性**：面对 `10^8`–`10^9` 量级的炉温/热值基线叠加微小波动时，避免精度坍缩或负方差；面对夹杂突增带来的极大/极小异常评分时，避免指数运算上溢、下溢及除零故障。
3. **因果边界与无效数据零污染**：严格以因果水位线隔离超前时间窗样本；清炉、空坩埚、维护填充及非法浮点占位记录必须完全零贡献，不进入计数、均值、权重与梯度累积。
4. **规则代际一致性与迟到撤回可逆性**：规则版本升级或回滚时，跨模块状态通过 `smelt_epoch_db` 统一传播；迟到分片撤回使用高精度定点减法实现无残差可逆回退。
5. **流式线性内存占用**：聚合器仅维护炉膛级固定大小充分统计量，不缓存全量历史样本或二次方交互矩阵。

## 2. 模块拓扑（DAG）

```text
crucible_tap_intake (Level 0)      smelt_epoch_db (Level 0)
        |       \                       /        |
        |        \                     /         |
        v         v                   v          |
dross_assay_scaler    oxide_burst_gate           |
        \                /                       |
         v              v                        |
       hearth_shard_merge (Level 2)              |
                |                                |
                v                                v
             refining_grad_step (Level 3) <------+
                |
                v
        alloy_equiv_probe (Level 4)
                |
                v
      coordinator / cli / http_api
```

所有跨子包依赖仅通过目标子包的 `dto.py`、`facade.py` 或 `__init__.py` 导入，严禁环状依赖与跨模块私有符号访问。

## 3. 数值对齐与状态传播机制

### 3.1 规范排序与 24 位定点分片归约

`crucible_tap_intake` 在完成因果水位线截断与掩码标记后，按 `(hearth_id, sample_ts_ms, tap_id)` 对有效样本执行确定性排序。`hearth_shard_merge` 在 24 位十进制精度上下文下将每条有效记录的标准化特征向量、氧化加权系数与目标残差累加至炉膛充分统计量 `HearthShardAcc`。

由于高精度定点加法满足结合律与交换律（在统一量化标度下），任意分片合并与迟到分片精确撤回均可产生与原始顺序无关的确定性结果。

### 3.2 锚点平移缩放与零方差保护

`dross_assay_scaler` 在计算批内均值与方差前，先选取首条有效记录（或按规范键最小的有效记录）的指标值作为平移锚点，将所有数值减去该锚点后再以高精度十进制累积一阶与二阶中心矩，彻底消除高基线数值相减导致的有效位丢失。当有效样本数为 0 或方差低于极小阈值时，直接返回 0.0 中性标准化结果，防止除零或非有限值扩散。

### 3.3 极端氧化突增门控与持久化炉膛隔离生命周期

`oxide_burst_gate` 根据当前激活规则 `SmeltEpochRule` 计算每个有效样本的夹杂突增风险分。归一化权重阶段先减去批内有效最大有限分值，并对极小负偏移进行下界截断，再计算指数权重与归一化系数，从而在极端分值区间内完全消除上溢与全零下溢；同时依据 `oxide_alert_ceiling` 对异常炉膛生成批内隔离裁决。

批内裁决只描述“本批看到了什么”，跨批次的告警粘性与复产策略由同包子包中的 `HearthQuarantineManager`（`QuarantinePolicy`）承担，状态为每个 `(epoch_version, hearth_id)` 维护一组定长计数器（状态、峰值、越限样本数、连续清洁读数、首次/末次告警时间、放行次数、最近裁决码），不缓存任何原始样本：

- **触发**：任一有效读数 `oxide_ppm > ceiling` 立即 `ACTIVE → QUARANTINED`，当批即把该炉膛全部记录排除出缩放拟合与分片归约（缩放仅拟合在役炉膛），因此回执配比与“其余炉膛整批计算”共用同一统计锚点与定点归约，digest 逐位一致。
- **保持**：后续批次缺少该炉膛样本时产生 `hearth_sample_missing_hold`；空批或仅清炉/掩码记录产生 `empty_or_purge_batch_no_evidence`；两种情况都不推进清洁计数，隔离集合原样进入回执与 `GET /state`。
- **放行（迟滞 + 确认）**：默认要求连续 2 个读数 `≤ recovery_ceiling = ceiling × 0.9`（可注入 `QuarantinePolicy` 覆盖）才 `QUARANTINED → ACTIVE`；`(recovery_ceiling, ceiling]` 迟滞区间读数清零 streak，隔离期内再次越限立即重置并写 `quarantine_reaffirmed`。这在“复产过早再超标”与“等待过久耽误除渣”之间给出可配置的确定性折衷。
- **可解释回执**：每次观察产出 `QuarantineDecision`（稳定 `reason_code` + 中文 `explanation` + 进度 `clean_streak/clean_required`），随批次回执 `quarantine` 块返回，并把状态 upsert 到 SQLite `hearth_quarantine` 表、把 `quarantine_started/reaffirmed/held/released` 事件追加到 `quarantine_events` 表。协调器启动时按激活代际装载状态，因此进程中断重启后告警不丢；清炉空批在状态机层即被判定为无证据，不可能解除告警。隔离状态按代际分表主键，换版/回滚经 `_sync_epoch_isolation` 切换到目标代际的持久视图。
- **乱序补齐等价**：`AlloyEquivProbeService.run_quarantine_backfill_parity` 以完整规范证据集导出的隔离集合为参考，把同一数据集分别按规范微批、随机乱序分块、尖峰最后补齐、按炉膛分片、单批乱序回放；缩放矩跨块精确合并、24 位定点归约满足结合/交换律，五条路径的梯度、权重、均值与 digest 与整批参考严格一致（容差 `1e-12`，digest 相同）。该探针与 `bench` 共用流式归约内核，隔离逻辑只增加炉膛级 O(1) 状态更新，不引入样本缓存或二次方结构。

协调器在归约层维护两条视图：`_hearth_accs` 是所有已提交分片的原始可逆账本（撤回仍按定点减法精确回退，`fault-replay` 的 digest 不变量保持）；批次回执与 `GET /state` 的 `merged_summary`/`hearth_snapshots` 则按当前持久隔离集合过滤，使“告警炉膛拉偏全炉配比”在累计口径上也被消除。

### 3.4 规则代际跨模块传播与回滚隔离

`smelt_epoch_db` 使用 SQLite WAL 模式并强制 `BEGIN IMMEDIATE` 事务，维护三张核心表：
- `smelt_epochs`：精炼规则代际表（版本号、限幅范数、夹杂告警上限、衰减因子、步长、状态）。
- `tap_commits`：批次提交幂等记录与撤回状态表（`commit_key` 唯一约束）。
- `hearth_snapshots`：按代际和炉膛保存的检查点摘要。

`oxide_burst_gate`、`hearth_shard_merge` 与 `refining_grad_step` 均显式携带并校验 `epoch_version`。当触发版本切换或回滚时，`refining_grad_step` 自动清空并隔离旧代际累积梯度，防止历史配比梯度污染新激活代际。

## 4. 二期演进预留设计

1. **混合动态微批打包对齐**：在 `CrucibleTapRecord` 预留 `alloy_grade` 字段，后续可在 `hearth_shard_merge` 按 `(epoch_version, alloy_grade, hearth_id)` 进行多合金牌号交错微批隔离归约。
2. **灰度双代际影子回滚隔离**：在 `smelt_epoch_db` 中预留 `shadow_epoch_version` 状态位，允许主代际与影子代际并行接收同一批取样并对比梯度偏移，无需中断在线精炼调度。
3. **自适应离群炉膛降权与增量对账快照**：`OxideVerdict.adaptive_decay_hint` 已提供连续告警窗口衰减接口，`HearthQuarantineManager` 已落地跨批/跨重启的硬隔离与迟滞清洁确认生命周期及 `quarantine_events` 审计；后续可在此基础上把隔离时长/连续窗口反馈到梯度衰减，并在 `hearth_snapshots` 支持按检查点序列号增量回放对账。
