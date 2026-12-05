# 规格与数据契约规范（SPEC）

本文档定义 `cloud_sku_index` 七个独立子包之间的数据结构契约、核心数值与排序公式、SQLite WAL 状态传播约定、原因码字典及跨模块守恒不变量。

## 1. 模块依赖有向无环图（DAG）

跨模块依赖严格遵循无环拓扑，仅通过各子包的 `contracts.py`、`service.py` 或 `__init__.py` 公开接口衔接：

- `M1 flavor_stream_intake`：无模块间依赖（仅依赖 `core`）
- `M2 az_attr_indexer` → `M1.contracts`
- `M4 shard_pointer_vault`：无模块间依赖（仅依赖 `core`）
- `M3 capacity_tombstone_gc` → `M4.contracts`, `M4.service`
- `M5 zone_rollback_guard` → `M4.contracts`, `M4.service`, `M3.contracts`, `M3.service`
- `M6 spec_facet_querier` → `M2.contracts`, `M4.contracts`, `M4.service`, `M3.contracts`, `M3.service`
- `M7 compute_index_ledger` → `M4.contracts`, `M4.service`, `M3.contracts`, `M3.service`, `M5.contracts`

## 2. 核心实体与主键约定

- **复合机型主键（`sku_key`）**：`<az_code>::<sku_id>`（例如 `cn-east-1a::ecs.gn8v.8xlarge`）。同一规格在不同可用区拥有独立库存、墓碑与活跃态。
- **半开预留时间窗（`ReservationWindow`）**：`[start_ts, end_ts)`，归属判定为 `start_ts <= event_ts < end_ts`。边界时刻 `event_ts == end_ts` 归入下一相邻窗口 `[end_ts, end_ts + window_seconds)`。
- **因果水位线（`cutoff_ts`）**：所有 `event_ts > cutoff_ts` 的事件在进入任何统计、去重或倒排分片构建前立即隔离，原因码记为 `FUTURE_TS_LEAK`。

## 3. 核心数学与排序公式

### 3.1 Welford 单趟在线归约与零方差防护（M2）

对数值特征集合 `F = {vcpu, memory_gib, nvme_gb, net_gbps, price_per_hr}`，按样本序列 `x_1, ..., x_n` 单趟更新：

- `delta = x_i - mean_{i-1}`
- `mean_i = mean_{i-1} + delta / i`
- `delta_2 = x_i - mean_i`
- `M2_i = M2_{i-1} + delta * delta_2`
- `var = max(0.0, M2_n / n)`
- `std_safe = sqrt(var + eps)`，默认 `eps = 1e-12`
- 若 `var <= 1e-18`，标记 `is_constant = True` 且标准化向量分量直接置 `0.0`；否则 `z = (x - mean) / std_safe`。
- 数值容限：相对高精度参考方差绝对误差 `< 1e-9`（即使在 `1e7 + 1e-3` 大常数偏移分布下）。

### 3.2 多规则优先级裁决（M3）

当多条策略规则同时命中同一 `(az_code, sku_id)` 的容量/故障信号时，所有命中规则按元组 `(-priority, rule_id)` 排序：

- 首元素决定 `winning_action ∈ {TOMBSTONE, PROTECT, SOFT_THROTTLE}` 与 `winning_rule_id`；
- 若命中规则包含 ≥2 种不同动作，标记 `has_conflict = True` 并记录 `conflict_actions` 与 `matched_rule_ids`；
- 裁决结果对输入规则注册顺序严格置换不变。

### 3.3 双路 RRF 秩融合与 IPS 曝光纠偏（M6）

- 词法通道（BM25）：`k1 = 1.2, b = 0.75`，按得分降序、主键升序转为 1-based 秩 `r_lex`。
- 规格近邻通道：在 Welford 归一化空间计算欧氏距离 `d`，近邻得分 `1 / (1 + d)`，转为 1-based 秩 `r_spec`。
- RRF 融合得分：`score_rrf(u) = w_lex / (rrf_k + r_lex(u)) + w_spec / (rrf_k + r_spec(u))`（默认 `rrf_k = 60`）。
- 尺度不变性：将任一通道原始分乘以任意正系数 `c > 0`，两路秩向量与 `score_rrf` 精确不变。
- IPS 曝光纠偏：对历史曝光位置 `pos >= 1`，定义 `propensity(pos) = max(floor, pos^(-gamma))`（默认 `gamma = 0.7, floor = 0.15`），逆倾向权重 `w_ips = 1 / propensity(pos)`，纠偏效用 `utility = score_rrf * w_ips`。

### 3.4 复合配置指纹（M5）

缓存有效键按 `sha256(canonical_json({code_version, upstream_config, generation, tombstone_digest}))` 计算。任意上游超参、分桶边界、世代或墓碑集合变化均导致指纹漂移，命中即自动驱逐旧项并返回 `CACHE_STALE_INVALIDATED`。

## 4. SQLite WAL 跨模块状态传播

数据库强制开启 `PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;`：

1. `shard_pointers` 与 `shard_snapshots`（M4）：在同一 `BEGIN IMMEDIATE` 事务中落盘快照并按 `WHERE namespace=? AND lock_version=?` 推进指针；陈旧版本返回 `STALE_VERSION_CONFLICT`（HTTP 409）。
2. `sku_tombstones`（M3）：墓碑记录显式绑定 `(namespace, generation, sku_key)`；GC 仅回收 `generation < min_retained_generation AND generation != active_generation`。
3. `rollback_events`（M5）：异常批次满足售罄率超限、活跃机型低于下限、隔离率超限或探活失败时，经 M4 乐观锁回退至上一健康世代，清空命名空间缓存并写入回滚审计。
4. `reconcile_ledger`（M7）：汇总指针、分片文档、墓碑与回滚历史，落库台账并通过 `tempfile + fsync + os.replace` 原子写出带 `sheet_sha256` 的核验单 JSON。

## 5. 错误码与退化状态码表

| 状态/错误码 | 所属模块 | 含义 |
|---|---|---|
| `FUTURE_TS_LEAK` | M1 | `event_ts > cutoff_ts`，隔离防未来时间穿越 |
| `HALF_OPEN_UPPER_BOUND_EXCLUDED` | M1 | `event_ts == window_end_ts`，违反半开区间右开约定 |
| `STALE_VERSION_CONFLICT` | M4 | `expected_version != actual_version`，乐观锁拒绝陈旧覆盖 |
| `STAGE_DAG_CYCLE` | M5 | 计算阶段依赖图存在有向环 |
| `CACHE_STALE_INVALIDATED` | M5 | 上游配置或墓碑指纹变化，自动驱逐陈旧缓存 |
| `EMPTY_ACTIVE_RESULT` | M6 | 无满足筛选条件的活跃机型 |
| `ALL_MATCHES_TOMBSTONED` | M6 | 匹配机型已全部在当前世代被撤单墓碑屏蔽 |
| `EMPTY_POSITIVE_SET` | M6 | 评测查询无正样本，规避 `0/0` 除零并安全返回 `0.0` |
| `ZOMBIE_SKUS_EXPOSED` | M7 | 观测返回集与当前世代墓碑存在交集，触发对账告警 |
